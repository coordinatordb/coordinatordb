/*!
 * Multi-stage distributed DAG orchestrator ([`DagExecutionState`], wave-by-wave scatter,
 * and streaming root gather) over [`DistributedDag`] and [`ExchangeHub`].
 *
 * Replaces single-hop SQL-rewriting shuffles with a unified plan-driven execution engine:
 * - Intermediate waves (`0..K-1`) run in topological order with full intra-wave parallelism
 *   across all live shards, spilling overflow wire blocks to disk via [`ExchangeInbox`] so
 *   bounded `QueryWorkerPool` threads can never deadlock waiting on upstream producers.
 * - Consumed inboxes from wave `w - 1` are released immediately when wave `w` finishes.
 * - The final wave (`K`) streams compressed columnar blocks directly into [`GatherStream`]
 *   (O(1) unsorted or O(K) k-way merge) with early `LIMIT` abort via [`ShuffleStreamCleanup`].
 * - Single-stage `AllShards -> Gather` queries skip `REQUEST_SHUFFLE_PREPARE` completely.
 */

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use coordinator_columns::{
    Block, BlockSchema, Column, NullKeyPolicy, WireCompression, encode_block_wire_chunked,
    partition_block_by_hash,
};
use coordinator_plan::{
    ClusterStats, DagGroupByMode, DagJoinMode, DagPlanConfig, DagStage, DistributedDag,
    ExchangeRouting, StageOutput, StagePlacement, format_distributed_dag,
};
use coordinator_sql::{ExplainFormat, ExplainOptions, Literal, Setting};
use coordinator_storage::TableStatsSnapshot;
use coordinator_types::{DataType, Error, ErrorCode, QueryParams, QueryResult, Value};

use crate::coordinator::{ClusterLogLevel, NodeCoordinator};
use crate::exchange::ExchangeHub;
use crate::explain_analyze::{
    DistributedAnalyzeProfile, DistributedStageProfile, MeasuredLocalStream, MeasuredRemoteStream,
    ShardStageMetrics, SharedShardCounters, describe_dag_stage, elapsed_ns,
    format_distributed_coordinator_explain_json, format_distributed_dag_json, ns_to_ms,
    stage_routing_label,
};
use crate::gather::{
    GatherSortKey, GatherSpec, GatherStream, RemoteStreamSource, ShuffleStreamCleanup,
};
use crate::topology::{NodeEndpoint, OnNodeError, RemoteMember};
use crate::transport::{
    DagStageOutputTarget, DagStageScatterRequest, DagStageStreamRequest, LocalBlockStream,
    NodeTransport, RemoteResultStream, ShuffleInputSpec, ShuffleMode, ShufflePrepareRequest,
    ShufflePushSink, is_transport_error,
};

const SHUFFLE_WIRE_CHUNK_LIMIT: usize = 4 * 1024 * 1024;
static NEXT_DAG_EXCHANGE_SEQ: AtomicU64 = AtomicU64::new(1);

/** Session/cluster execution policy for distributed queries (`distributed_execution_mode`). */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DistributedExecutionMode {
    /** Level-1 fast-path for trivial single-table scatter-merge, multi-stage DAG for all else. */
    #[default]
    Auto,
    /** Force multi-stage distributed DAG even for single-table queries. */
    Dag,
    /** Force legacy Level-2 single-coordinator streaming execution. */
    Coordinator,
}

impl DistributedExecutionMode {
    pub fn from_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("auto") {
            Some(Self::Auto)
        } else if name.eq_ignore_ascii_case("dag") {
            Some(Self::Dag)
        } else if name.eq_ignore_ascii_case("coordinator") {
            Some(Self::Coordinator)
        } else {
            None
        }
    }
}

/** Session/cluster execution policy for distributed `JOIN` (`distributed_join_mode`). */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DistributedJoinMode {
    #[default]
    Auto,
    Shuffle,
    Broadcast,
    Coordinator,
}

impl DistributedJoinMode {
    pub fn from_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("auto") {
            Some(Self::Auto)
        } else if name.eq_ignore_ascii_case("shuffle") {
            Some(Self::Shuffle)
        } else if name.eq_ignore_ascii_case("broadcast") {
            Some(Self::Broadcast)
        } else if name.eq_ignore_ascii_case("coordinator") {
            Some(Self::Coordinator)
        } else {
            None
        }
    }
}

/** Session/cluster execution policy for distributed `GROUP BY` (`distributed_group_by_mode`). */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DistributedGroupByMode {
    #[default]
    Auto,
    Shuffle,
    Scatter,
    Coordinator,
}

impl DistributedGroupByMode {
    pub fn from_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("auto") {
            Some(Self::Auto)
        } else if name.eq_ignore_ascii_case("shuffle") {
            Some(Self::Shuffle)
        } else if name.eq_ignore_ascii_case("scatter") {
            Some(Self::Scatter)
        } else if name.eq_ignore_ascii_case("coordinator") {
            Some(Self::Coordinator)
        } else {
            None
        }
    }
}

/** Effective per-request distributed execution knobs merged from `ClusterConfig` and `SETTINGS`. */
#[derive(Debug, Clone, Copy)]
pub struct EffectiveShuffleSettings {
    pub execution_mode: DistributedExecutionMode,
    pub join_mode: DistributedJoinMode,
    pub group_by_mode: DistributedGroupByMode,
    pub compression: WireCompression,
    pub broadcast_threshold_bytes: u64,
    pub optimizer: coordinator_plan::PlannerSettings,
}

/** Extract effective distributed execution settings from `settings` over cluster defaults. */
pub fn effective_shuffle_settings(
    settings: &[Setting],
    default_compression: WireCompression,
    default_broadcast_threshold: u64,
) -> EffectiveShuffleSettings {
    let mut out = EffectiveShuffleSettings {
        execution_mode: DistributedExecutionMode::Auto,
        join_mode: DistributedJoinMode::Auto,
        group_by_mode: DistributedGroupByMode::Auto,
        compression: default_compression,
        broadcast_threshold_bytes: default_broadcast_threshold,
        optimizer: coordinator_plan::PlannerSettings::default(),
    };
    for s in settings {
        if s.name.eq_ignore_ascii_case("distributed_execution_mode") {
            if let Literal::Text(val) = &s.value
                && let Some(mode) = DistributedExecutionMode::from_name(val)
            {
                out.execution_mode = mode;
            }
        } else if s.name.eq_ignore_ascii_case("distributed_join_mode") {
            if let Literal::Text(val) = &s.value
                && let Some(mode) = DistributedJoinMode::from_name(val)
            {
                out.join_mode = mode;
            }
        } else if s.name.eq_ignore_ascii_case("distributed_group_by_mode") {
            if let Literal::Text(val) = &s.value
                && let Some(mode) = DistributedGroupByMode::from_name(val)
            {
                out.group_by_mode = mode;
            }
        } else if s.name.eq_ignore_ascii_case("cluster_compression") {
            if let Literal::Text(val) = &s.value
                && let Some(comp) = WireCompression::from_name(val)
            {
                out.compression = comp;
            }
        } else if s
            .name
            .eq_ignore_ascii_case("shuffle_broadcast_threshold_bytes")
            && let Literal::Number(n) = &s.value
            && let Ok(bytes) = n.text.parse::<u64>()
        {
            out.broadcast_threshold_bytes = bytes;
        } else if s.name.eq_ignore_ascii_case("enable_cbo") {
            if let Some(b) = parse_bool_setting(&s.value) {
                out.optimizer.enable_cbo = b;
            }
        } else if s.name.eq_ignore_ascii_case("enable_join_reordering") {
            if let Some(b) = parse_bool_setting(&s.value) {
                out.optimizer.enable_join_reordering = b;
            }
        } else if s.name.eq_ignore_ascii_case("enable_runtime_bloom_filters") {
            if let Some(b) = parse_bool_setting(&s.value) {
                out.optimizer.enable_runtime_bloom_filters = b;
            }
        } else if s.name.eq_ignore_ascii_case("read_merged_final") {
            if let Some(b) = parse_bool_setting(&s.value) {
                out.optimizer.read_merged_final = b;
            }
        } else if s.name.eq_ignore_ascii_case("runtime_filter_max_bytes")
            && let Literal::Number(n) = &s.value
            && let Ok(bytes) = n.text.parse::<u64>()
        {
            out.optimizer.runtime_filter_max_bytes = bytes;
        }
    }
    out
}

fn parse_bool_setting(lit: &Literal) -> Option<bool> {
    match lit {
        Literal::True => Some(true),
        Literal::False => Some(false),
        Literal::Number(n) => match n.text.as_str() {
            "0" => Some(false),
            "1" => Some(true),
            _ => None,
        },
        _ => None,
    }
}

/** Explicit lifecycle state machine of one multi-stage distributed DAG execution. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DagExecutionState {
    /** Syncing catalog, collecting ClusterStats, and slicing Plan into a DistributedDag. */
    Planning,
    /** Preparing bounded/spillable ExchangeHub inboxes across participating nodes. */
    PreparingInboxes,
    /** Executing all stages in topological wave `wave` across target nodes. */
    RunningWave { wave: u16, total_waves: u16 },
    /** Streaming final root stage blocks into coordinator's GatherStream. */
    StreamingRoot,
    /** Completed cleanly. */
    Completed,
    /** Aborted on error or timeout; best-effort ABORT broadcast to all participants. */
    Aborted {
        failed_wave: Option<u16>,
        reason: String,
    },
}

/** RAII guard that broadcasts `REQUEST_SHUFFLE_ABORT` if DAG preparation or any wave fails. */
struct DagAbortGuard {
    exchange_hub: Arc<ExchangeHub>,
    exchange_id: u128,
    transport: Arc<dyn NodeTransport>,
    remote_endpoints: Vec<NodeEndpoint>,
    armed: bool,
}

impl DagAbortGuard {
    fn new(
        exchange_hub: Arc<ExchangeHub>,
        exchange_id: u128,
        transport: Arc<dyn NodeTransport>,
        remote_endpoints: Vec<NodeEndpoint>,
    ) -> Self {
        Self {
            exchange_hub,
            exchange_id,
            transport,
            remote_endpoints,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    fn abort_now(&mut self, reason: &str) {
        if !self.armed {
            return;
        }
        self.armed = false;
        self.exchange_hub.abort(
            self.exchange_id,
            Error::new(ErrorCode::QueryWasCancelled, reason.to_owned()),
        );
        if !self.remote_endpoints.is_empty() {
            Arc::clone(&self.transport).shuffle_abort_many(
                std::mem::take(&mut self.remote_endpoints),
                self.exchange_id,
                reason.to_owned(),
            );
        }
    }
}

impl Drop for DagAbortGuard {
    fn drop(&mut self) {
        self.abort_now("distributed DAG execution aborted");
    }
}

/** Prepared final wave ready to be attached to the local root stream + `GatherStream`. */
pub(crate) struct PreparedDagRoot {
    exchange_id: u128,
    dag: DistributedDag,
    cluster_stats: ClusterStats,
    dag_config: DagPlanConfig,
    sql: String,
    params: QueryParams,
    gtx_id: Option<u128>,
    remote_streams: Vec<(Arc<RemoteMember>, Box<dyn RemoteResultStream>)>,
    remote_endpoints: Vec<NodeEndpoint>,
    prepared_inboxes: bool,
}

/** Outcome of preparing a multi-stage DAG before opening the local root stream. */
pub(crate) enum DagPrepared {
    /** Entire query executes locally on the coordinator without remote stages. */
    LocalOnly,
    /** Prepared multi-stage or 1-stage distributed root ready to stream. */
    Root(Box<PreparedDagRoot>),
}

fn fresh_exchange_id(node_id: &str) -> u128 {
    let seq = NEXT_DAG_EXCHANGE_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in node_id.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x00000100000001B3);
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0u64, |d| d.as_nanos() as u64);
    (u128::from(hash ^ nanos) << 64) | u128::from(seq)
}

fn build_dag_plan_config(shard_count: usize, eff: EffectiveShuffleSettings) -> DagPlanConfig {
    let join_mode = match eff.join_mode {
        DistributedJoinMode::Broadcast => DagJoinMode::Broadcast,
        DistributedJoinMode::Shuffle => DagJoinMode::Shuffle,
        DistributedJoinMode::Auto | DistributedJoinMode::Coordinator => DagJoinMode::Auto,
    };
    let group_by_mode = match eff.group_by_mode {
        DistributedGroupByMode::Shuffle => DagGroupByMode::Shuffle,
        DistributedGroupByMode::Auto
        | DistributedGroupByMode::Scatter
        | DistributedGroupByMode::Coordinator => DagGroupByMode::Auto,
    };
    DagPlanConfig {
        shard_count,
        broadcast_threshold_bytes: eff.broadcast_threshold_bytes,
        join_mode,
        group_by_mode,
        optimizer: eff.optimizer,
    }
}

fn should_force_coordinator_level2(eff: EffectiveShuffleSettings) -> bool {
    eff.execution_mode == DistributedExecutionMode::Coordinator
        || eff.join_mode == DistributedJoinMode::Coordinator
        || eff.group_by_mode == DistributedGroupByMode::Coordinator
}

/** Optional counters populated only when `EXPLAIN ANALYZE` runs a local DAG scatter stage. */
#[derive(Default)]
struct LocalScatterStats {
    rows: u64,
    wire_bytes: u64,
}

impl NodeCoordinator {
    /**
     * Execute one intermediate DAG stage locally (`REQUEST_DAG_STAGE_SCATTER`):
     * compiles `stage_id` deterministically, reads local storage and/or prepared
     * `ExchangeHub` inboxes, fans out every block across `req.outputs` (zero-copy local
     * push + compressed p2p wire push), sends EOFs, and immediately releases `consumed_inputs`.
     */
    pub fn execute_local_dag_scatter(
        &self,
        local: &mut dyn crate::transport::LocalExecutor,
        req: &DagStageScatterRequest,
    ) -> Result<(), Error> {
        self.execute_local_dag_scatter_inner(local, req, None)
    }

    fn execute_local_dag_scatter_inner(
        &self,
        local: &mut dyn crate::transport::LocalExecutor,
        req: &DagStageScatterRequest,
        mut stats: Option<&mut LocalScatterStats>,
    ) -> Result<(), Error> {
        let snap = self.topology().snapshot();
        let local_id = snap.self_config.id.as_str();

        // Build per-channel target endpoint lists and persistent p2p push sinks upfront.
        struct ChannelSinks {
            input_idx: u16,
            mode: ShuffleMode,
            emit_columns: Option<usize>,
            local_bucket: Option<usize>,
            target_members: Vec<Option<Arc<RemoteMember>>>,
            sinks: Vec<Option<Box<dyn ShufflePushSink>>>,
        }

        let mut channels: Vec<ChannelSinks> = Vec::with_capacity(req.outputs.len());
        for out in &req.outputs {
            if out.target_shard_ids.is_empty() {
                continue;
            }
            let mut target_members = Vec::with_capacity(out.target_shard_ids.len());
            let mut local_bucket = None;
            for (idx, target_id) in out.target_shard_ids.iter().enumerate() {
                if target_id == local_id {
                    local_bucket = Some(idx);
                    target_members.push(None);
                } else {
                    let member = snap.find_peer_by_id(target_id).ok_or_else(|| {
                        Error::new(
                            ErrorCode::ConfigurationError,
                            format!(
                                "DAG stage target peer '{target_id}' is not configured in local topology"
                            ),
                        )
                    })?;
                    target_members.push(Some(member));
                }
            }
            let mut sinks = Vec::with_capacity(target_members.len());
            for member_opt in &target_members {
                match member_opt {
                    None => sinks.push(None),
                    Some(member) => {
                        let sink = match self.transport().open_shuffle_push(
                            &member.endpoint,
                            req.exchange_id,
                            out.input_idx,
                            &req.sender_id,
                        ) {
                            Ok(sink) => sink,
                            Err(err) => {
                                if is_transport_error(&err) {
                                    self.mark_member_offline(member, &err);
                                }
                                return Err(err);
                            }
                        };
                        sinks.push(Some(sink));
                    }
                }
            }
            // Replace KeepLocal(_) sentinel with this worker's actual bucket index in this channel.
            let mode = match &out.mode {
                ShuffleMode::Broadcast => ShuffleMode::Broadcast,
                ShuffleMode::HashPartition {
                    key_columns,
                    key_collations,
                    null_policy,
                } => {
                    let resolved_null = match null_policy {
                        NullKeyPolicy::KeepLocal(_) => {
                            NullKeyPolicy::KeepLocal(local_bucket.unwrap_or(0))
                        }
                        other => *other,
                    };
                    ShuffleMode::HashPartition {
                        key_columns: key_columns.clone(),
                        key_collations: key_collations.clone(),
                        null_policy: resolved_null,
                    }
                }
            };
            channels.push(ChannelSinks {
                input_idx: out.input_idx,
                mode,
                emit_columns: out.emit_columns,
                local_bucket,
                target_members,
                sinks,
            });
        }

        let exchange_source = if req.consumed_inputs.is_empty() {
            None
        } else {
            Some(self.exchange_hub().exchange_source(req.exchange_id)?)
        };

        let run_result: Result<(), Error> = (|| {
            let mut stream = local.execute_dag_stage_stream(
                &req.sql,
                &req.settings,
                &req.params,
                &req.cluster_stats,
                req.dag_config,
                req.stage_id,
                req.plan_fingerprint,
                exchange_source,
            )?;

            while let Some(block) = stream.next_block()? {
                if block.rows() == 0 {
                    continue;
                }
                if let Some(st) = stats.as_deref_mut() {
                    st.rows = st.rows.saturating_add(block.rows() as u64);
                }
                for ch in &mut channels {
                    let target_count = ch.target_members.len();
                    match &ch.mode {
                        ShuffleMode::Broadcast => {
                            let to_send = trim_leading_columns(&block, ch.emit_columns)?;
                            let mut cached_frames: Option<Vec<Vec<u8>>> = None;
                            for (idx, sink_opt) in ch.sinks.iter_mut().enumerate() {
                                if let Some(sink) = sink_opt.as_mut() {
                                    if cached_frames.is_none() {
                                        let mut frames = Vec::new();
                                        encode_block_wire_chunked(
                                            &to_send,
                                            req.compression,
                                            SHUFFLE_WIRE_CHUNK_LIMIT,
                                            |frame| {
                                                frames.push(frame.to_vec());
                                                Ok(())
                                            },
                                        )?;
                                        cached_frames = Some(frames);
                                    }
                                    for frame in cached_frames.as_ref().expect("encoded") {
                                        if let Some(st) = stats.as_deref_mut() {
                                            st.wire_bytes =
                                                st.wire_bytes.saturating_add(frame.len() as u64);
                                        }
                                        if let Err(err) = sink.push_block(frame) {
                                            if is_transport_error(&err)
                                                && let Some(m) = ch.target_members[idx].as_ref()
                                            {
                                                self.mark_member_offline(m, &err);
                                            }
                                            return Err(err);
                                        }
                                    }
                                } else {
                                    self.exchange_hub().push_local(
                                        req.exchange_id,
                                        ch.input_idx,
                                        to_send.clone(),
                                    )?;
                                }
                            }
                        }
                        ShuffleMode::HashPartition {
                            key_columns,
                            key_collations,
                            null_policy,
                        } => {
                            let buckets = partition_block_by_hash(
                                &block,
                                key_columns,
                                key_collations,
                                target_count,
                                *null_policy,
                            )?;
                            for (idx, bucket_opt) in buckets.into_iter().enumerate() {
                                let Some(bucket) = bucket_opt else {
                                    continue;
                                };
                                if bucket.rows() == 0 {
                                    continue;
                                }
                                let trimmed = trim_leading_columns(&bucket, ch.emit_columns)?;
                                if let Some(sink) = ch.sinks[idx].as_mut() {
                                    let member_ref = ch.target_members[idx].as_ref();
                                    encode_block_wire_chunked(
                                        &trimmed,
                                        req.compression,
                                        SHUFFLE_WIRE_CHUNK_LIMIT,
                                        |frame| {
                                            if let Some(st) = stats.as_deref_mut() {
                                                st.wire_bytes = st
                                                    .wire_bytes
                                                    .saturating_add(frame.len() as u64);
                                            }
                                            if let Err(err) = sink.push_block(frame) {
                                                if is_transport_error(&err)
                                                    && let Some(m) = member_ref
                                                {
                                                    self.mark_member_offline(m, &err);
                                                }
                                                return Err(err);
                                            }
                                            Ok(())
                                        },
                                    )?;
                                } else {
                                    self.exchange_hub().push_local(
                                        req.exchange_id,
                                        ch.input_idx,
                                        trimmed,
                                    )?;
                                }
                            }
                        }
                    }
                }
            }

            // Emit EOFs on every channel target.
            for ch in channels {
                for (idx, sink_opt) in ch.sinks.into_iter().enumerate() {
                    if let Some(sink) = sink_opt {
                        if let Err(err) = sink.finish() {
                            if is_transport_error(&err)
                                && let Some(m) = ch.target_members[idx].as_ref()
                            {
                                self.mark_member_offline(m, &err);
                            }
                            return Err(err);
                        }
                    } else if ch.local_bucket == Some(idx) {
                        self.exchange_hub().mark_eof(
                            req.exchange_id,
                            ch.input_idx,
                            &req.sender_id,
                        )?;
                    }
                }
            }
            Ok(())
        })();

        // Release consumed wave (w - 1) inboxes and spill files immediately once drained.
        if !req.consumed_inputs.is_empty() {
            self.exchange_hub()
                .release_inputs(req.exchange_id, &req.consumed_inputs);
        }
        run_result
    }

    /**
     * Collect cluster-wide [`ClusterStats`] in parallel across the local shard and all
     * live remote shards for every user table referenced by `sql`.
     */
    pub(crate) fn collect_cluster_stats_for_sql(
        &self,
        local: &mut dyn crate::transport::LocalExecutor,
        sql: &str,
        settings: &[Setting],
        params: &QueryParams,
        workers: &[Arc<RemoteMember>],
    ) -> Result<ClusterStats, Error> {
        let tables = local.collect_select_user_tables(sql, settings, params)?;
        if tables.is_empty() {
            return Ok(ClusterStats::new());
        }
        let mut stats = ClusterStats::new();
        // Start with local shard stats.
        for (db, table) in &tables {
            if let Ok(Some(local_st)) = local.table_stats(db, table) {
                stats.insert((db.clone(), table.clone()), local_st);
            }
        }
        if workers.is_empty() {
            return Ok(stats);
        }
        // Fetch metadata-only stats from all live remote shards concurrently.
        let mut requests = Vec::with_capacity(tables.len() * workers.len());
        let mut req_keys = Vec::with_capacity(tables.len() * workers.len());
        for (db, table) in &tables {
            for w in workers {
                requests.push((w.endpoint.clone(), db.clone(), table.clone()));
                req_keys.push((db.clone(), table.clone()));
            }
        }
        let outcomes = Arc::clone(self.transport())
            .start_table_stats_many(requests)
            .wait();
        for (key, res) in req_keys.into_iter().zip(outcomes) {
            if let Ok(Some(st)) = res {
                let entry = stats
                    .entry(key)
                    .or_insert(TableStatsSnapshot { rows: 0, bytes: 0 });
                entry.rows = entry.rows.saturating_add(st.rows);
                entry.bytes = entry.bytes.saturating_add(st.bytes);
            }
        }
        Ok(stats)
    }

    /**
     * Render a distributed `EXPLAIN [(options...)] SELECT` showing the exact multi-stage
     * [`DistributedDag`] that the cluster will execute for `select_sql`.
     */
    pub(crate) fn run_explain_distributed(
        &self,
        local: &mut dyn crate::transport::LocalExecutor,
        options: ExplainOptions,
        select_sql: &str,
        settings: &[Setting],
        select_settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let eff = self.effective_settings_for_query(local, settings, select_settings);
        if should_force_coordinator_level2(eff) || !self.transport().supports_shuffle() {
            let reason =
                "Distributed Plan: Level-2 Coordinator Streaming (forced by settings or transport)";
            let text = if options.format == Some(ExplainFormat::Json) {
                format_distributed_coordinator_explain_json(reason)
            } else {
                format!("{reason}\n")
            };
            return Ok(QueryResult {
                columns: vec!["explain".to_owned()],
                types: vec![DataType::String],
                rows: vec![vec![Value::string(text)]],
            });
        }
        let workers = if let Some(gtx) = local.active_dtx_id() {
            self.dtx_pinned_workers(gtx)?
        } else {
            self.live_remote_workers()?
        };
        let params = QueryParams::empty();
        let cluster_stats =
            self.collect_cluster_stats_for_sql(local, select_sql, settings, &params, &workers)?;
        let shard_count = 1 + workers.len();
        let dag_config = build_dag_plan_config(shard_count, eff);
        let dag = local.plan_distributed_dag(
            select_sql,
            settings,
            &params,
            &cluster_stats,
            dag_config,
        )?;
        let text = if options.format == Some(ExplainFormat::Json) {
            format_distributed_dag_json(&dag)
        } else {
            format_distributed_dag(&dag)
        };
        Ok(QueryResult {
            columns: vec!["explain".to_owned()],
            types: vec![DataType::String],
            rows: vec![vec![Value::string(text)]],
        })
    }

    /**
     * Execute a distributed `SELECT` through the real multi-stage DAG engine while
     * recording per-stage and per-shard latency, row, wire-byte, and skew telemetry for
     * `EXPLAIN ANALYZE`.
     *
     * Falls back cleanly to Level-2 coordinator profiling when forced by settings,
     * transport capabilities, or asymmetric topology.
     */
    pub(crate) fn run_explain_analyze_dag(
        &self,
        local: &mut dyn crate::transport::LocalExecutor,
        current_db: &str,
        stmt_sql: &str,
        settings: &[Setting],
        select_settings: &[Setting],
    ) -> Result<DistributedAnalyzeProfile, Error> {
        let eff = self.effective_settings_for_query(local, settings, select_settings);
        if should_force_coordinator_level2(eff) || !self.transport().supports_shuffle() {
            return self.run_explain_analyze_coordinator(local, current_db, stmt_sql, settings);
        }
        if eff.execution_mode != DistributedExecutionMode::Dag && self.has_mixed_versions() {
            self.record_dag_mixed_version_fallback();
            self.log_cluster(
                ClusterLogLevel::Warning,
                "Multi-stage DAG EXPLAIN ANALYZE fell back to Level-2 streaming because cluster nodes are running mixed versions during rolling upgrade",
            );
            return self.run_explain_analyze_coordinator(local, current_db, stmt_sql, settings);
        }

        match self.run_explain_analyze_dag_once(local, current_db, stmt_sql, settings, eff) {
            Ok(profile) => Ok(profile),
            Err(err)
                if eff.execution_mode != DistributedExecutionMode::Dag
                    && is_dag_fallback_error(&err) =>
            {
                self.log_cluster(
                    ClusterLogLevel::Warning,
                    &format!(
                        "Multi-stage DAG EXPLAIN ANALYZE fell back to Level-2 streaming: {err}"
                    ),
                );
                self.run_explain_analyze_coordinator(local, current_db, stmt_sql, settings)
            }
            Err(err) => Err(err),
        }
    }

    fn run_explain_analyze_dag_once(
        &self,
        local: &mut dyn crate::transport::LocalExecutor,
        current_db: &str,
        stmt_sql: &str,
        settings: &[Setting],
        eff: EffectiveShuffleSettings,
    ) -> Result<DistributedAnalyzeProfile, Error> {
        let planning_start = Instant::now();
        let gtx_id = local.active_dtx_id();
        let workers = if let Some(gtx) = gtx_id {
            self.dtx_pinned_workers(gtx)?
        } else {
            self.live_remote_workers()?
        };
        if workers.is_empty() {
            return self.run_explain_analyze_coordinator(local, current_db, stmt_sql, settings);
        }

        let snap = self.topology().snapshot();
        let local_id = snap.self_config.id.clone();
        let mut all_shard_ids = Vec::with_capacity(1 + workers.len());
        all_shard_ids.push(local_id.clone());
        for w in &workers {
            all_shard_ids.push(w.endpoint.id.clone());
        }

        let catalog_version = self.local_catalog_version();
        let params = QueryParams::empty();
        let cluster_stats =
            self.collect_cluster_stats_for_sql(local, stmt_sql, settings, &params, &workers)?;
        let dag_config = build_dag_plan_config(all_shard_ids.len(), eff);
        let dag =
            local.plan_distributed_dag(stmt_sql, settings, &params, &cluster_stats, dag_config)?;
        let planning_ms = ns_to_ms(elapsed_ns(planning_start));

        if dag.is_coordinator_only() {
            let exec_start = Instant::now();
            let mut stream = local.query_local_stream(stmt_sql, settings)?;
            let output_columns = stream.columns().to_vec();
            let mut output_rows = 0u64;
            while let Some(block) = stream.next_block()? {
                output_rows = output_rows.saturating_add(block.rows() as u64);
            }
            let exec_ms = ns_to_ms(elapsed_ns(exec_start));
            let stage_desc = dag.stage(dag.root_stage).map_or_else(
                || "CoordinatorOnly".to_owned(),
                |s| describe_dag_stage(&s.root),
            );
            let stage = DistributedStageProfile::new(
                dag.root_stage,
                0,
                StagePlacement::CoordinatorOnly.as_str(),
                "Gather",
                stage_desc,
                exec_ms,
                output_rows,
                0,
                vec![ShardStageMetrics {
                    shard_id: local_id,
                    wall_ms: exec_ms,
                    rows: output_rows,
                    wire_bytes: 0,
                }],
            );
            return Ok(DistributedAnalyzeProfile {
                execution_mode: "distributed_dag",
                planning_ms,
                execution_ms: exec_ms,
                output_rows,
                output_columns,
                plan_fingerprint: Some(dag.plan_fingerprint),
                stages: vec![stage],
                search_metrics: None,
            });
        }

        if let Some(gtx) = gtx_id {
            self.ensure_remotes_enlisted_many(gtx, &workers, current_db)?;
        }

        let exec_start = Instant::now();
        let exchange_id = fresh_exchange_id(&local_id);
        let remote_endpoints: Vec<NodeEndpoint> =
            workers.iter().map(|w| w.endpoint.clone()).collect();
        let mut guard = DagAbortGuard::new(
            Arc::clone(self.exchange_hub()),
            exchange_id,
            Arc::clone(self.transport()),
            remote_endpoints.clone(),
        );

        let needs_exchange = !dag.is_single_stage_gather();

        // Step 1: Prepare ALL exchange inboxes across the entire DAG in ONE RPC per worker.
        if needs_exchange {
            let (local_specs, remote_specs) = collect_prepare_specs(&dag, all_shard_ids.len());
            let buffer_bytes = self.config().shuffle_buffer_bytes;
            let timeout_ms = self.config().shuffle_timeout_ms;

            if !local_specs.is_empty() {
                self.exchange_hub().prepare(
                    exchange_id,
                    &local_specs,
                    buffer_bytes,
                    std::time::Duration::from_millis(timeout_ms),
                )?;
            }
            if !remote_specs.is_empty() {
                let remote_req = ShufflePrepareRequest {
                    exchange_id,
                    inputs: remote_specs,
                    buffer_bytes,
                    timeout_ms,
                };
                let results = Arc::clone(self.transport())
                    .start_shuffle_prepare_many(remote_endpoints.clone(), remote_req)
                    .wait();
                let mut first_err: Option<Error> = None;
                for (member, res) in workers.iter().zip(results) {
                    if let Err(err) = res {
                        if is_transport_error(&err) {
                            self.mark_member_offline(member, &err);
                        }
                        if first_err.is_none() {
                            first_err = Some(err);
                        }
                    }
                }
                if let Some(err) = first_err {
                    guard.abort_now(err.message());
                    return Err(err);
                }
            }
        }

        let mut stage_profiles: Vec<DistributedStageProfile> = Vec::with_capacity(dag.stages.len());

        // Step 2: Execute intermediate waves `0 .. (total_waves - 1)` with per-shard timing.
        let total_waves = dag.total_waves;
        let final_wave = total_waves.saturating_sub(1);
        for wave in 0..final_wave {
            let wave_start = Instant::now();
            let wave_stages: Vec<&DagStage> =
                dag.stages.iter().filter(|s| s.wave == wave).collect();

            let mut remote_tasks: Vec<(u16, Arc<RemoteMember>, DagStageScatterRequest)> =
                Vec::new();
            let mut local_tasks: Vec<(u16, DagStageScatterRequest)> = Vec::new();

            for stage in &wave_stages {
                let StageOutput::Distribute(ref channels) = stage.output else {
                    continue;
                };
                let outputs: Vec<DagStageOutputTarget> = channels
                    .iter()
                    .map(|ch| {
                        let target_shard_ids = match ch.target_placement {
                            StagePlacement::AllShards => all_shard_ids.clone(),
                            StagePlacement::CoordinatorOnly => vec![local_id.clone()],
                        };
                        let mode = match &ch.routing {
                            ExchangeRouting::Broadcast => ShuffleMode::Broadcast,
                            ExchangeRouting::HashPartition {
                                key_columns,
                                key_collations,
                                null_policy,
                                ..
                            } => ShuffleMode::HashPartition {
                                key_columns: key_columns.clone(),
                                key_collations: key_collations.clone(),
                                null_policy: *null_policy,
                            },
                        };
                        let emit_columns = match &ch.routing {
                            ExchangeRouting::HashPartition { emit_columns, .. } => *emit_columns,
                            ExchangeRouting::Broadcast => None,
                        };
                        DagStageOutputTarget {
                            input_idx: ch.input_idx,
                            mode,
                            target_shard_ids,
                            emit_columns,
                        }
                    })
                    .collect();
                let consumed_inputs: Vec<u16> =
                    stage.inputs.iter().map(|inp| inp.input_idx).collect();

                local_tasks.push((
                    stage.id,
                    DagStageScatterRequest {
                        exchange_id,
                        stage_id: stage.id,
                        catalog_version,
                        plan_fingerprint: dag.plan_fingerprint,
                        sender_id: local_id.clone(),
                        current_db: current_db.to_owned(),
                        sql: stmt_sql.to_owned(),
                        params: params.clone(),
                        cluster_stats: cluster_stats.clone(),
                        dag_config,
                        outputs: outputs.clone(),
                        consumed_inputs: consumed_inputs.clone(),
                        compression: eff.compression,
                        settings: settings.to_vec(),
                        gtx_id,
                        identity: local.execution_identity(),
                    },
                ));

                if stage.placement == StagePlacement::AllShards {
                    for w in &workers {
                        remote_tasks.push((
                            stage.id,
                            Arc::clone(w),
                            DagStageScatterRequest {
                                exchange_id,
                                stage_id: stage.id,
                                catalog_version,
                                plan_fingerprint: dag.plan_fingerprint,
                                sender_id: w.endpoint.id.clone(),
                                current_db: current_db.to_owned(),
                                sql: stmt_sql.to_owned(),
                                params: params.clone(),
                                cluster_stats: cluster_stats.clone(),
                                dag_config,
                                outputs: outputs.clone(),
                                consumed_inputs: consumed_inputs.clone(),
                                compression: eff.compression,
                                settings: settings.to_vec(),
                                gtx_id,
                                identity: local.execution_identity(),
                            },
                        ));
                    }
                }
            }

            let pending = if remote_tasks.is_empty() {
                None
            } else {
                let rpc_inputs: Vec<(NodeEndpoint, DagStageScatterRequest)> = remote_tasks
                    .iter()
                    .map(|(_, m, r)| (m.endpoint.clone(), r.clone()))
                    .collect();
                Some(Arc::clone(self.transport()).start_dag_stage_scatter_many_timed(rpc_inputs))
            };

            let mut local_by_stage: HashMap<u16, (u64, LocalScatterStats)> = HashMap::new();
            let mut local_err: Option<Error> = None;
            for (stage_id, lreq) in &local_tasks {
                let mut lstats = LocalScatterStats::default();
                let t0 = Instant::now();
                if let Err(err) =
                    self.execute_local_dag_scatter_inner(local, lreq, Some(&mut lstats))
                {
                    local_err = Some(err);
                    break;
                }
                local_by_stage.insert(*stage_id, (elapsed_ns(t0), lstats));
            }
            // Abort local and remote exchange inboxes before joining in-flight remote
            // scatter RPCs so workers pushing into this doomed exchange fail fast instead
            // of running to completion or waiting for `shuffle_timeout_ms`.
            if let Some(err) = &local_err {
                guard.abort_now(err.message());
            }

            let remote_results = pending.map(|p| p.wait()).unwrap_or_default();
            let mut remote_by_stage: HashMap<u16, Vec<(String, u64)>> = HashMap::new();
            let mut first_err = local_err;
            for ((stage_id, member, _), (res, r_ns)) in remote_tasks.iter().zip(remote_results) {
                match res {
                    Ok(()) => {
                        remote_by_stage
                            .entry(*stage_id)
                            .or_default()
                            .push((member.shard_id.clone(), r_ns));
                    }
                    Err(err) => {
                        if is_transport_error(&err) {
                            self.mark_member_offline(member, &err);
                        }
                        if first_err.is_none() {
                            first_err = Some(err);
                        }
                    }
                }
            }
            if let Some(err) = first_err {
                guard.abort_now(err.message());
                return Err(err);
            }

            let wave_wall_ms = ns_to_ms(elapsed_ns(wave_start));
            for stage in wave_stages {
                let incoming_wire: u64 = match &stage.output {
                    StageOutput::Distribute(channels) => channels
                        .iter()
                        .map(|ch| {
                            self.exchange_hub()
                                .inbox_wire_bytes(exchange_id, ch.input_idx)
                        })
                        .fold(0u64, |acc, b| acc.saturating_add(b)),
                    StageOutput::Gather { .. } => 0,
                };
                let (local_ns, lstats) = local_by_stage
                    .remove(&stage.id)
                    .unwrap_or((0, LocalScatterStats::default()));
                let remotes = remote_by_stage.remove(&stage.id).unwrap_or_default();
                let single_remote_wire = if remotes.len() == 1 { incoming_wire } else { 0 };
                let mut shard_metrics = Vec::with_capacity(1 + remotes.len());
                shard_metrics.push(ShardStageMetrics {
                    shard_id: local_id.clone(),
                    wall_ms: ns_to_ms(local_ns),
                    rows: lstats.rows,
                    wire_bytes: lstats.wire_bytes,
                });
                for (shard_id, r_ns) in remotes {
                    shard_metrics.push(ShardStageMetrics {
                        shard_id,
                        wall_ms: ns_to_ms(r_ns),
                        rows: 0,
                        wire_bytes: single_remote_wire,
                    });
                }
                let exchange_bytes = lstats.wire_bytes.saturating_add(incoming_wire);
                let stage_wall_ms = shard_metrics
                    .iter()
                    .map(|m| m.wall_ms)
                    .fold(0.0f64, f64::max)
                    .max(wave_wall_ms);
                stage_profiles.push(DistributedStageProfile::new(
                    stage.id,
                    stage.wave,
                    stage.placement.as_str(),
                    stage_routing_label(&stage.output),
                    describe_dag_stage(&stage.root),
                    stage_wall_ms,
                    lstats.rows,
                    exchange_bytes,
                    shard_metrics,
                ));
            }
        }

        // Step 3: Execute final root stage and drain GatherStream while recording per-shard metrics.
        let root_start = Instant::now();
        let root_stage = dag
            .stage(dag.root_stage)
            .ok_or_else(|| Error::internal("missing root stage in DistributedDag"))?;
        let consumed_inputs: Vec<u16> = root_stage.inputs.iter().map(|i| i.input_idx).collect();

        let mut remote_streams: Vec<(Arc<RemoteMember>, Box<dyn RemoteResultStream>, u64)> =
            Vec::new();
        if root_stage.placement == StagePlacement::AllShards {
            let stream_req = DagStageStreamRequest {
                exchange_id,
                stage_id: dag.root_stage,
                catalog_version,
                plan_fingerprint: dag.plan_fingerprint,
                current_db: current_db.to_owned(),
                sql: stmt_sql.to_owned(),
                params: params.clone(),
                cluster_stats: cluster_stats.clone(),
                dag_config,
                consumed_inputs,
                settings: settings.to_vec(),
                gtx_id,
                identity: local.execution_identity(),
            };
            let opened = Arc::clone(self.transport())
                .open_dag_stage_streams_timed(remote_endpoints.clone(), stream_req);
            let mut first_err: Option<Error> = None;
            for (member, (res, open_ns)) in workers.iter().zip(opened) {
                match res {
                    Ok(stream) => remote_streams.push((Arc::clone(member), stream, open_ns)),
                    Err(err) => {
                        if is_transport_error(&err) {
                            self.mark_member_offline(member, &err);
                        }
                        if first_err.is_none() {
                            first_err = Some(err);
                        }
                    }
                }
            }
            if let Some(err) = first_err {
                guard.abort_now(err.message());
                return Err(err);
            }
        }

        guard.disarm();
        let cleanup = if needs_exchange {
            Some(ShuffleStreamCleanup::new(
                Arc::clone(self.exchange_hub()),
                exchange_id,
                Arc::clone(self.transport()),
                remote_endpoints,
            ))
        } else {
            None
        };

        let exchange_source = if !root_stage.inputs.is_empty() {
            Some(self.exchange_hub().exchange_source(exchange_id)?)
        } else {
            None
        };

        let local_open_t0 = Instant::now();
        let raw_local_stream = match local.execute_dag_stage_stream(
            stmt_sql,
            settings,
            &params,
            &cluster_stats,
            dag_config,
            dag.root_stage,
            dag.plan_fingerprint,
            exchange_source,
        ) {
            Ok(s) => s,
            Err(err) => {
                drop(cleanup);
                return Err(err);
            }
        };
        let local_open_ns = elapsed_ns(local_open_t0);

        let columns = raw_local_stream.columns().to_vec();
        let types = raw_local_stream.types().to_vec();
        let total_cols = columns.len().min(types.len());

        let local_counters = SharedShardCounters::new(local_id, local_open_ns);
        let mut all_counters: Vec<Arc<SharedShardCounters>> =
            Vec::with_capacity(1 + remote_streams.len());
        all_counters.push(Arc::clone(&local_counters));

        let measured_local: Box<dyn LocalBlockStream + '_> = Box::new(MeasuredLocalStream::new(
            raw_local_stream,
            Arc::clone(&local_counters),
        ));

        let (spec, sources): (GatherSpec, Vec<Box<dyn LocalBlockStream + '_>>) =
            if root_stage.placement == StagePlacement::CoordinatorOnly {
                (
                    GatherSpec {
                        sort_keys: Vec::new(),
                        hidden_sort_count: 0,
                        offset: 0,
                        limit: None,
                    },
                    vec![measured_local],
                )
            } else {
                let spec = match &root_stage.output {
                    StageOutput::Gather {
                        order_by,
                        limit,
                        offset,
                        visible_columns,
                        ..
                    } => GatherSpec {
                        sort_keys: order_by
                            .iter()
                            .map(|k| GatherSortKey {
                                col_index: k.column,
                                order: k.order,
                            })
                            .collect(),
                        hidden_sort_count: total_cols.saturating_sub(*visible_columns),
                        offset: usize::try_from(*offset).unwrap_or(usize::MAX),
                        limit: limit.map(|l| usize::try_from(l).unwrap_or(usize::MAX)),
                    },
                    _ => GatherSpec {
                        sort_keys: Vec::new(),
                        hidden_sort_count: 0,
                        offset: 0,
                        limit: None,
                    },
                };
                let mut sources: Vec<Box<dyn LocalBlockStream + '_>> =
                    Vec::with_capacity(1 + remote_streams.len());
                sources.push(measured_local);
                // Inside an active distributed transaction, never silently skip a failed shard.
                let on_node_error = if gtx_id.is_some() {
                    OnNodeError::Fail
                } else {
                    self.config().on_node_error
                };
                for (member, rstream, open_ns) in remote_streams {
                    let counters = SharedShardCounters::new(member.shard_id.clone(), open_ns);
                    all_counters.push(Arc::clone(&counters));
                    let measured_remote: Box<dyn RemoteResultStream> =
                        Box::new(MeasuredRemoteStream::new(rstream, counters));
                    let transport_cb = Arc::clone(self.transport());
                    let member_cb = Arc::clone(&member);
                    let src = RemoteStreamSource::new(
                        measured_remote,
                        on_node_error,
                        Some(Box::new(move |err| {
                            if is_transport_error(err) {
                                member_cb.mark_offline(err.message().to_owned());
                                transport_cb.on_node_offline(&member_cb.endpoint.id);
                            }
                        })),
                    );
                    sources.push(Box::new(src));
                }
                (spec, sources)
            };

        let mut gather = GatherStream::new(columns, types, sources, spec, cleanup);
        let output_columns = gather.columns().to_vec();
        let mut output_rows = 0u64;
        while let Some(block) = gather.next_block()? {
            output_rows = output_rows.saturating_add(block.rows() as u64);
        }
        drop(gather);

        let root_wall_ms = ns_to_ms(elapsed_ns(root_start));
        let shard_metrics: Vec<ShardStageMetrics> =
            all_counters.iter().map(|c| c.snapshot()).collect();
        let root_rows: u64 = shard_metrics
            .iter()
            .fold(0u64, |acc, m| acc.saturating_add(m.rows));
        let root_exchange_bytes: u64 = shard_metrics
            .iter()
            .fold(0u64, |acc, m| acc.saturating_add(m.wire_bytes));
        stage_profiles.push(DistributedStageProfile::new(
            root_stage.id,
            root_stage.wave,
            root_stage.placement.as_str(),
            stage_routing_label(&root_stage.output),
            describe_dag_stage(&root_stage.root),
            root_wall_ms,
            root_rows,
            root_exchange_bytes,
            shard_metrics,
        ));

        let execution_ms = ns_to_ms(elapsed_ns(exec_start));
        Ok(DistributedAnalyzeProfile {
            execution_mode: "distributed_dag",
            planning_ms,
            execution_ms,
            output_rows,
            output_columns,
            plan_fingerprint: Some(dag.plan_fingerprint),
            stages: stage_profiles,
            search_metrics: None,
        })
    }

    /**
     * Plan and execute a distributed `SELECT` via the unified multi-stage DAG engine,
     * returning a pull-based columnar [`LocalBlockStream`].
     */
    pub(crate) fn run_distributed_dag_stream<'a>(
        &'a self,
        local: &'a mut dyn crate::transport::LocalExecutor,
        current_db: &str,
        stmt_sql: &str,
        settings: &[Setting],
        select_settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        let eff = self.effective_settings_for_query(local, settings, select_settings);
        if should_force_coordinator_level2(eff) || !self.transport().supports_shuffle() {
            return self.run_level2_stream(local, current_db, stmt_sql, settings);
        }
        if eff.execution_mode != DistributedExecutionMode::Dag && self.has_mixed_versions() {
            self.record_dag_mixed_version_fallback();
            self.log_cluster(
                ClusterLogLevel::Warning,
                "Multi-stage DAG fell back to Level-2 streaming because cluster nodes are running mixed versions during rolling upgrade",
            );
            return self.run_level2_stream(local, current_db, stmt_sql, settings);
        }

        let prepared =
            match self.prepare_distributed_dag(local, current_db, stmt_sql, settings, eff) {
                Ok(prep) => prep,
                Err(err)
                    if eff.execution_mode != DistributedExecutionMode::Dag
                        && is_dag_fallback_error(&err) =>
                {
                    self.log_cluster(
                        ClusterLogLevel::Warning,
                        &format!("Multi-stage DAG fell back to Level-2 streaming: {err}"),
                    );
                    return self.run_level2_stream(local, current_db, stmt_sql, settings);
                }
                Err(err) => return Err(err),
            };

        match prepared {
            DagPrepared::LocalOnly => local.query_local_stream(stmt_sql, settings),
            DagPrepared::Root(root) => self.finish_dag_root_stream(local, *root, settings),
        }
    }

    /**
     * Execute Planning -> Prepare -> Waves `0..(K-1)` -> Open Remote Root Streams with
     * one automatic retry on pre-stream worker transport failure so a newly unreachable
     * primary is marked offline and replaced by a live replica (or skipped under
     * `on_node_error = skip`, or rejected immediately under `on_node_error = fail` when
     * no live replica exists).
     */
    fn prepare_distributed_dag(
        &self,
        local: &mut dyn crate::transport::LocalExecutor,
        current_db: &str,
        stmt_sql: &str,
        settings: &[Setting],
        eff: EffectiveShuffleSettings,
    ) -> Result<DagPrepared, Error> {
        let has_any_replica = self
            .topology()
            .snapshot()
            .remote_shards
            .iter()
            .any(|s| !s.replicas.is_empty());
        for attempt in 0..2 {
            match self.prepare_distributed_dag_once(local, current_db, stmt_sql, settings, eff) {
                Ok(res) => return Ok(res),
                Err(err)
                    if attempt == 0
                        && local.active_dtx_id().is_none()
                        && is_transport_error(&err)
                        && (self.config().on_node_error == OnNodeError::Skip
                            || has_any_replica) =>
                {
                    self.log_cluster(
                        ClusterLogLevel::Warning,
                        &format!(
                            "DAG stage worker failed before root stream; retrying once: {err}"
                        ),
                    );
                }
                Err(err) => return Err(err),
            }
        }
        unreachable!("loop always returns on attempt 1")
    }

    fn prepare_distributed_dag_once(
        &self,
        local: &mut dyn crate::transport::LocalExecutor,
        current_db: &str,
        stmt_sql: &str,
        settings: &[Setting],
        eff: EffectiveShuffleSettings,
    ) -> Result<DagPrepared, Error> {
        let mut _state = DagExecutionState::Planning;
        let gtx_id = local.active_dtx_id();
        let workers = if let Some(gtx) = gtx_id {
            self.dtx_pinned_workers(gtx)?
        } else {
            self.live_remote_workers()?
        };
        if workers.is_empty() {
            return Ok(DagPrepared::LocalOnly);
        }

        let snap = self.topology().snapshot();
        let local_id = snap.self_config.id.clone();
        let mut all_shard_ids = Vec::with_capacity(1 + workers.len());
        all_shard_ids.push(local_id.clone());
        for w in &workers {
            all_shard_ids.push(w.endpoint.id.clone());
        }

        let catalog_version = self.local_catalog_version();
        let params = QueryParams::empty();
        let cluster_stats =
            self.collect_cluster_stats_for_sql(local, stmt_sql, settings, &params, &workers)?;
        let dag_config = build_dag_plan_config(all_shard_ids.len(), eff);
        let dag =
            local.plan_distributed_dag(stmt_sql, settings, &params, &cluster_stats, dag_config)?;

        // Pure single-node query (no remote work at all).
        if dag.is_coordinator_only() {
            return Ok(DagPrepared::LocalOnly);
        }

        if let Some(gtx) = gtx_id {
            self.ensure_remotes_enlisted_many(gtx, &workers, current_db)?;
        }

        let exchange_id = fresh_exchange_id(&local_id);
        let remote_endpoints: Vec<NodeEndpoint> =
            workers.iter().map(|w| w.endpoint.clone()).collect();
        let mut guard = DagAbortGuard::new(
            Arc::clone(self.exchange_hub()),
            exchange_id,
            Arc::clone(self.transport()),
            remote_endpoints.clone(),
        );

        let needs_exchange = !dag.is_single_stage_gather();

        // Step 1: Prepare ALL exchange inboxes across the entire DAG in ONE RPC per worker.
        if needs_exchange {
            _state = DagExecutionState::PreparingInboxes;
            let (local_specs, remote_specs) = collect_prepare_specs(&dag, all_shard_ids.len());
            let buffer_bytes = self.config().shuffle_buffer_bytes;
            let timeout_ms = self.config().shuffle_timeout_ms;

            if !local_specs.is_empty() {
                self.exchange_hub().prepare(
                    exchange_id,
                    &local_specs,
                    buffer_bytes,
                    std::time::Duration::from_millis(timeout_ms),
                )?;
            }
            if !remote_specs.is_empty() {
                let remote_req = ShufflePrepareRequest {
                    exchange_id,
                    inputs: remote_specs,
                    buffer_bytes,
                    timeout_ms,
                };
                let results = Arc::clone(self.transport())
                    .start_shuffle_prepare_many(remote_endpoints.clone(), remote_req)
                    .wait();
                let mut first_err: Option<Error> = None;
                for (member, res) in workers.iter().zip(results) {
                    if let Err(err) = res {
                        if is_transport_error(&err) {
                            self.mark_member_offline(member, &err);
                        }
                        if first_err.is_none() {
                            first_err = Some(err);
                        }
                    }
                }
                if let Some(err) = first_err {
                    guard.abort_now(err.message());
                    return Err(err);
                }
            }
        }

        // Step 2: Execute intermediate waves `0 .. (total_waves - 1)` in topological order.
        let total_waves = dag.total_waves;
        let final_wave = total_waves.saturating_sub(1);
        for wave in 0..final_wave {
            _state = DagExecutionState::RunningWave { wave, total_waves };
            let wave_stages: Vec<&DagStage> =
                dag.stages.iter().filter(|s| s.wave == wave).collect();

            // Launch all remote scatter tasks for all stages in this wave concurrently,
            // while running local scatter tasks on the coordinator thread.
            let mut remote_tasks: Vec<(Arc<RemoteMember>, DagStageScatterRequest)> = Vec::new();
            let mut local_tasks: Vec<DagStageScatterRequest> = Vec::new();

            for stage in wave_stages {
                let StageOutput::Distribute(ref channels) = stage.output else {
                    continue;
                };
                let outputs: Vec<DagStageOutputTarget> = channels
                    .iter()
                    .map(|ch| {
                        let target_shard_ids = match ch.target_placement {
                            StagePlacement::AllShards => all_shard_ids.clone(),
                            StagePlacement::CoordinatorOnly => vec![local_id.clone()],
                        };
                        let mode = match &ch.routing {
                            ExchangeRouting::Broadcast => ShuffleMode::Broadcast,
                            ExchangeRouting::HashPartition {
                                key_columns,
                                key_collations,
                                null_policy,
                                ..
                            } => ShuffleMode::HashPartition {
                                key_columns: key_columns.clone(),
                                key_collations: key_collations.clone(),
                                null_policy: *null_policy,
                            },
                        };
                        let emit_columns = match &ch.routing {
                            ExchangeRouting::HashPartition { emit_columns, .. } => *emit_columns,
                            ExchangeRouting::Broadcast => None,
                        };
                        DagStageOutputTarget {
                            input_idx: ch.input_idx,
                            mode,
                            target_shard_ids,
                            emit_columns,
                        }
                    })
                    .collect();
                let consumed_inputs: Vec<u16> =
                    stage.inputs.iter().map(|inp| inp.input_idx).collect();

                local_tasks.push(DagStageScatterRequest {
                    exchange_id,
                    stage_id: stage.id,
                    catalog_version,
                    plan_fingerprint: dag.plan_fingerprint,
                    sender_id: local_id.clone(),
                    current_db: current_db.to_owned(),
                    sql: stmt_sql.to_owned(),
                    params: params.clone(),
                    cluster_stats: cluster_stats.clone(),
                    dag_config,
                    outputs: outputs.clone(),
                    consumed_inputs: consumed_inputs.clone(),
                    compression: eff.compression,
                    settings: settings.to_vec(),
                    gtx_id,
                    identity: local.execution_identity(),
                });

                if stage.placement == StagePlacement::AllShards {
                    for w in &workers {
                        remote_tasks.push((
                            Arc::clone(w),
                            DagStageScatterRequest {
                                exchange_id,
                                stage_id: stage.id,
                                catalog_version,
                                plan_fingerprint: dag.plan_fingerprint,
                                sender_id: w.endpoint.id.clone(),
                                current_db: current_db.to_owned(),
                                sql: stmt_sql.to_owned(),
                                params: params.clone(),
                                cluster_stats: cluster_stats.clone(),
                                dag_config,
                                outputs: outputs.clone(),
                                consumed_inputs: consumed_inputs.clone(),
                                compression: eff.compression,
                                settings: settings.to_vec(),
                                gtx_id,
                                identity: local.execution_identity(),
                            },
                        ));
                    }
                }
            }

            let pending = if remote_tasks.is_empty() {
                None
            } else {
                let rpc_inputs: Vec<(NodeEndpoint, DagStageScatterRequest)> = remote_tasks
                    .iter()
                    .map(|(m, r)| (m.endpoint.clone(), r.clone()))
                    .collect();
                Some(Arc::clone(self.transport()).start_dag_stage_scatter_many(rpc_inputs))
            };

            let mut local_err: Option<Error> = None;
            for lreq in &local_tasks {
                if let Err(err) = self.execute_local_dag_scatter(local, lreq) {
                    local_err = Some(err);
                    break;
                }
            }
            // Abort local and remote exchange inboxes before joining in-flight remote
            // scatter RPCs so workers pushing into this doomed exchange fail fast instead
            // of running to completion or waiting for `shuffle_timeout_ms`.
            if let Some(err) = &local_err {
                guard.abort_now(err.message());
            }

            let remote_results = pending.map(|p| p.wait()).unwrap_or_default();
            let mut first_err = local_err;
            for ((member, _), res) in remote_tasks.iter().zip(remote_results) {
                if let Err(err) = res {
                    if is_transport_error(&err) {
                        self.mark_member_offline(member, &err);
                    }
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
            if let Some(err) = first_err {
                _state = DagExecutionState::Aborted {
                    failed_wave: Some(wave),
                    reason: err.message().to_owned(),
                };
                guard.abort_now(err.message());
                return Err(err);
            }
        }

        // Step 3: Open streaming root stage on remote shards (if root runs on AllShards).
        _state = DagExecutionState::StreamingRoot;
        let root_stage = dag
            .stage(dag.root_stage)
            .ok_or_else(|| Error::internal("missing root stage in DistributedDag"))?;
        let consumed_inputs: Vec<u16> = root_stage.inputs.iter().map(|i| i.input_idx).collect();

        let mut remote_streams = Vec::new();
        if root_stage.placement == StagePlacement::AllShards {
            let stream_req = DagStageStreamRequest {
                exchange_id,
                stage_id: dag.root_stage,
                catalog_version,
                plan_fingerprint: dag.plan_fingerprint,
                current_db: current_db.to_owned(),
                sql: stmt_sql.to_owned(),
                params: params.clone(),
                cluster_stats: cluster_stats.clone(),
                dag_config,
                consumed_inputs,
                settings: settings.to_vec(),
                gtx_id,
                identity: local.execution_identity(),
            };
            let opened = Arc::clone(self.transport())
                .open_dag_stage_streams(remote_endpoints.clone(), stream_req);
            let mut first_err: Option<Error> = None;
            for (member, res) in workers.iter().zip(opened) {
                match res {
                    Ok(stream) => remote_streams.push((Arc::clone(member), stream)),
                    Err(err) => {
                        if is_transport_error(&err) {
                            self.mark_member_offline(member, &err);
                        }
                        if first_err.is_none() {
                            first_err = Some(err);
                        }
                    }
                }
            }
            if let Some(err) = first_err {
                guard.abort_now(err.message());
                return Err(err);
            }
        }

        guard.disarm();
        Ok(DagPrepared::Root(Box::new(PreparedDagRoot {
            exchange_id,
            dag,
            cluster_stats,
            dag_config,
            sql: stmt_sql.to_owned(),
            params,
            gtx_id,
            remote_streams,
            remote_endpoints,
            prepared_inboxes: needs_exchange,
        })))
    }

    /** Attach local root stage stream + remote streams into a streaming [`GatherStream`]. */
    fn finish_dag_root_stream<'a>(
        &'a self,
        local: &'a mut dyn crate::transport::LocalExecutor,
        root: PreparedDagRoot,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        let cleanup = if root.prepared_inboxes {
            Some(ShuffleStreamCleanup::new(
                Arc::clone(self.exchange_hub()),
                root.exchange_id,
                Arc::clone(self.transport()),
                root.remote_endpoints,
            ))
        } else {
            None
        };
        let root_stage = root
            .dag
            .stage(root.dag.root_stage)
            .ok_or_else(|| Error::internal("missing root stage in PreparedDagRoot"))?;
        let has_local_inboxes = !root_stage.inputs.is_empty();
        let exchange_source = if has_local_inboxes {
            Some(self.exchange_hub().exchange_source(root.exchange_id)?)
        } else {
            None
        };

        let local_stream = match local.execute_dag_stage_stream(
            &root.sql,
            settings,
            &root.params,
            &root.cluster_stats,
            root.dag_config,
            root.dag.root_stage,
            root.dag.plan_fingerprint,
            exchange_source,
        ) {
            Ok(s) => s,
            Err(err) => {
                drop(cleanup);
                return Err(err);
            }
        };

        // CoordinatorOnly root stage: wrap directly in GatherStream (1 source, zero copy) so
        // `ShuffleStreamCleanup` still runs on completion or early drop.
        if root_stage.placement == StagePlacement::CoordinatorOnly {
            let columns = local_stream.columns().to_vec();
            let types = local_stream.types().to_vec();
            let spec = GatherSpec {
                sort_keys: Vec::new(),
                hidden_sort_count: 0,
                offset: 0,
                limit: None,
            };
            return Ok(Box::new(GatherStream::new(
                columns,
                types,
                vec![local_stream],
                spec,
                cleanup,
            )));
        }

        let columns = local_stream.columns().to_vec();
        let types = local_stream.types().to_vec();
        let total_cols = columns.len().min(types.len());
        let spec = match &root_stage.output {
            StageOutput::Gather {
                order_by,
                limit,
                offset,
                visible_columns,
                ..
            } => GatherSpec {
                sort_keys: order_by
                    .iter()
                    .map(|k| GatherSortKey {
                        col_index: k.column,
                        order: k.order,
                    })
                    .collect(),
                hidden_sort_count: total_cols.saturating_sub(*visible_columns),
                offset: usize::try_from(*offset).unwrap_or(usize::MAX),
                limit: limit.map(|l| usize::try_from(l).unwrap_or(usize::MAX)),
            },
            _ => GatherSpec {
                sort_keys: Vec::new(),
                hidden_sort_count: 0,
                offset: 0,
                limit: None,
            },
        };

        let mut sources: Vec<Box<dyn LocalBlockStream + 'a>> =
            Vec::with_capacity(1 + root.remote_streams.len());
        sources.push(local_stream);
        // Inside an active distributed transaction, never silently skip a failed shard.
        let on_node_error = if root.gtx_id.is_some() {
            OnNodeError::Fail
        } else {
            self.config().on_node_error
        };
        for (member, rstream) in root.remote_streams {
            let transport_cb = Arc::clone(self.transport());
            let member_cb = Arc::clone(&member);
            let src = RemoteStreamSource::new(
                rstream,
                on_node_error,
                Some(Box::new(move |err| {
                    if is_transport_error(err) {
                        member_cb.mark_offline(err.message().to_owned());
                        transport_cb.on_node_offline(&member_cb.endpoint.id);
                    }
                })),
            );
            sources.push(Box::new(src));
        }

        Ok(Box::new(GatherStream::new(
            columns, types, sources, spec, cleanup,
        )))
    }
}

/** Collect all inbox specs to prepare on local coordinator vs remote shard workers. */
fn collect_prepare_specs(
    dag: &DistributedDag,
    shard_count: usize,
) -> (Vec<ShuffleInputSpec>, Vec<ShuffleInputSpec>) {
    let mut local_specs: HashMap<u16, ShuffleInputSpec> = HashMap::new();
    let mut remote_specs: HashMap<u16, ShuffleInputSpec> = HashMap::new();
    for stage in &dag.stages {
        let StageOutput::Distribute(ref channels) = stage.output else {
            continue;
        };
        let expected_senders = match stage.placement {
            StagePlacement::AllShards => shard_count,
            StagePlacement::CoordinatorOnly => 1,
        };
        for ch in channels {
            let spec = ShuffleInputSpec {
                input_idx: ch.input_idx,
                expected_senders,
                types: ch.schema.clone(),
            };
            local_specs.insert(ch.input_idx, spec.clone());
            if ch.target_placement == StagePlacement::AllShards {
                remote_specs.insert(ch.input_idx, spec);
            }
        }
    }
    let mut l: Vec<_> = local_specs.into_values().collect();
    l.sort_by_key(|s| s.input_idx);
    let mut r: Vec<_> = remote_specs.into_values().collect();
    r.sort_by_key(|s| s.input_idx);
    (l, r)
}

/** Zero-copy projection keeping only the leading `emit_columns` columns of `block`. */
fn trim_leading_columns(block: &Block, emit_columns: Option<usize>) -> Result<Block, Error> {
    let Some(keep) = emit_columns else {
        return Ok(block.clone());
    };
    if keep >= block.columns().len() {
        return Ok(block.clone());
    }
    let types = block.schema().types()[..keep].to_vec();
    let cols: Vec<Option<Column>> = block.columns()[..keep].to_vec();
    block.project(Arc::new(BlockSchema::new(types)), cols)
}

/** Whether a DAG error indicates asymmetric topology / unsupported transport / mixed-version mismatch safe to fall back to Level 2. */
fn is_dag_fallback_error(err: &Error) -> bool {
    matches!(
        err.error_code(),
        ErrorCode::ConfigurationError
            | ErrorCode::UnsupportedFeature
            | ErrorCode::IncompatibleProtocolVersion
            | ErrorCode::ClusterUpgradeBlocked
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Condvar, Mutex};
    use std::time::Duration;

    use coordinator_files::DiskSpace;
    use coordinator_plan::{OutputChannel, PlanNode, StageInput};
    use coordinator_sql::{NumberLiteral, NumberValue};

    use crate::topology::{ClusterConfig, NodeAuth, NodeTls, RemoteShardConfig, SelfNodeConfig};
    use crate::transport::{LocalDiskProbe, LocalExecutor, NodeStatusInfo, RemoteInsertStream};

    #[test]
    fn effective_shuffle_settings_propagates_read_merged_final() {
        let default_eff = effective_shuffle_settings(&[], WireCompression::Lz4, 16 * 1024 * 1024);
        assert!(!default_eff.optimizer.read_merged_final);

        let settings = vec![Setting {
            name: "read_merged_final".to_owned(),
            value: Literal::Number(NumberLiteral {
                text: "1".to_owned(),
                value: NumberValue::UInt64(1),
            }),
        }];
        let enabled = effective_shuffle_settings(&settings, WireCompression::Lz4, 16 * 1024 * 1024);
        assert!(enabled.optimizer.read_merged_final);

        let disabled_settings = vec![Setting {
            name: "read_merged_final".to_owned(),
            value: Literal::False,
        }];
        let disabled =
            effective_shuffle_settings(&disabled_settings, WireCompression::Lz4, 16 * 1024 * 1024);
        assert!(!disabled.optimizer.read_merged_final);
    }

    struct AbortUnblockedTransport {
        aborted: Arc<(Mutex<bool>, Condvar)>,
    }

    struct NoopPushSink;
    impl ShufflePushSink for NoopPushSink {
        fn push_block(&mut self, _wire_frame: &[u8]) -> Result<(), Error> {
            Ok(())
        }
        fn finish(self: Box<Self>) -> Result<(), Error> {
            Ok(())
        }
    }

    impl NodeTransport for AbortUnblockedTransport {
        fn probe_status(&self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
            Ok(NodeStatusInfo {
                free_bytes: 800,
                total_bytes: 1000,
                readonly: false,
                node_id: endpoint.id.clone(),
                server_version: "0.1.44".into(),
                ..NodeStatusInfo::default()
            })
        }
        fn query(
            &self,
            _endpoint: &NodeEndpoint,
            _current_db: &str,
            _sql: &str,
            _settings: &[Setting],
        ) -> Result<QueryResult, Error> {
            Err(Error::new(ErrorCode::UnsupportedFeature, "unused"))
        }
        fn begin_insert(
            &self,
            _endpoint: &NodeEndpoint,
            _current_db: &str,
            _prefix: &str,
            _format: &str,
            _settings: &[Setting],
        ) -> Result<Box<dyn RemoteInsertStream>, Error> {
            Err(Error::new(ErrorCode::UnsupportedFeature, "unused"))
        }
        fn supports_shuffle(&self) -> bool {
            true
        }
        fn shuffle_prepare(
            &self,
            _endpoint: &NodeEndpoint,
            _req: &ShufflePrepareRequest,
        ) -> Result<(), Error> {
            Ok(())
        }
        fn dag_stage_scatter(
            &self,
            _endpoint: &NodeEndpoint,
            _req: &DagStageScatterRequest,
        ) -> Result<(), Error> {
            // Simulate a remote worker blocked until the coordinator broadcasts
            // `REQUEST_SHUFFLE_ABORT`. If the coordinator waits for `pending` before
            // calling `guard.abort_now()`, this times out instead of unblocking immediately.
            let (lock, cv) = &*self.aborted;
            let guard = lock.lock().unwrap();
            let (guard, _) = cv
                .wait_timeout_while(guard, Duration::from_secs(2), |aborted| !*aborted)
                .unwrap();
            if *guard {
                Err(Error::new(
                    ErrorCode::QueryWasCancelled,
                    "aborted by coordinator",
                ))
            } else {
                Err(Error::new(
                    ErrorCode::TimeoutExceeded,
                    "coordinator waited on remote wave before aborting",
                ))
            }
        }
        fn shuffle_abort(
            &self,
            _endpoint: &NodeEndpoint,
            _exchange_id: u128,
            _reason: &str,
        ) -> Result<(), Error> {
            let (lock, cv) = &*self.aborted;
            *lock.lock().unwrap() = true;
            cv.notify_all();
            Ok(())
        }
        fn open_shuffle_push(
            &self,
            _endpoint: &NodeEndpoint,
            _exchange_id: u128,
            _input_idx: u16,
            _sender_id: &str,
        ) -> Result<Box<dyn ShufflePushSink>, Error> {
            Ok(Box::new(NoopPushSink))
        }
    }

    struct FailingStage0Local;

    impl LocalExecutor for FailingStage0Local {
        fn current_database(&self) -> &str {
            "default"
        }
        fn has_temporary_object(&self, _name: &str) -> bool {
            false
        }
        fn query_local(&mut self, _sql: &str, _settings: &[Setting]) -> Result<QueryResult, Error> {
            Err(Error::new(ErrorCode::UnsupportedFeature, "unused"))
        }
        fn insert_local_tsv(
            &mut self,
            _prefix: &str,
            _tsv_bytes: &[u8],
            _settings: &[Setting],
        ) -> Result<(), Error> {
            Ok(())
        }
        fn plan_distributed_dag(
            &mut self,
            _sql: &str,
            _settings: &[Setting],
            _params: &QueryParams,
            _cluster_stats: &ClusterStats,
            _dag_config: DagPlanConfig,
        ) -> Result<DistributedDag, Error> {
            let stage0 = DagStage {
                id: 0,
                wave: 0,
                placement: StagePlacement::AllShards,
                root: PlanNode::SingleRow,
                inputs: Vec::new(),
                output: StageOutput::Distribute(vec![OutputChannel {
                    input_idx: 0,
                    target_placement: StagePlacement::AllShards,
                    routing: ExchangeRouting::HashPartition {
                        key_columns: vec![0],
                        key_collations: vec![coordinator_types::Collation::Binary],
                        null_policy: NullKeyPolicy::HashNull,
                        emit_columns: None,
                    },
                    schema: vec![DataType::UInt64],
                }]),
                output_types: vec![DataType::UInt64],
                output_columns: vec!["id".into()],
            };
            let stage1 = DagStage {
                id: 1,
                wave: 1,
                placement: StagePlacement::AllShards,
                root: PlanNode::ExchangeScan {
                    input_idx: 0,
                    types: vec![DataType::UInt64],
                },
                inputs: vec![StageInput {
                    input_idx: 0,
                    upstream_stage: 0,
                    upstream_placement: StagePlacement::AllShards,
                    types: vec![DataType::UInt64],
                }],
                output: StageOutput::Gather {
                    order_by: Vec::new(),
                    limit: None,
                    offset: 0,
                    with_ties: false,
                    visible_columns: 1,
                },
                output_types: vec![DataType::UInt64],
                output_columns: vec!["id".into()],
            };
            Ok(DistributedDag {
                stages: vec![stage0, stage1],
                root_stage: 1,
                total_waves: 2,
                result_columns: vec!["id".into()],
                result_types: vec![DataType::UInt64],
                ctes: Vec::new(),
                subqueries: Vec::new(),
                generated: Vec::new(),
                plan_fingerprint: 0x1234,
            })
        }
        fn execute_dag_stage_stream<'a>(
            &'a mut self,
            _sql: &str,
            _settings: &[Setting],
            _params: &QueryParams,
            _cluster_stats: &ClusterStats,
            _dag_config: DagPlanConfig,
            _stage_id: u16,
            _expected_fingerprint: u64,
            _exchange_source: Option<Arc<dyn coordinator_storage::ExchangeSource>>,
        ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
            Err(Error::new(
                ErrorCode::InvalidArgument,
                "local stage 0 failed",
            ))
        }
    }

    struct StubDisk;
    impl LocalDiskProbe for StubDisk {
        fn disk_space(&self) -> Result<Option<DiskSpace>, Error> {
            Ok(Some(DiskSpace {
                free: 800,
                total: 1000,
            }))
        }
    }

    #[test]
    fn local_scatter_failure_aborts_remote_wave_before_waiting() {
        let aborted = Arc::new((Mutex::new(false), Condvar::new()));
        let transport = Arc::new(AbortUnblockedTransport {
            aborted: Arc::clone(&aborted),
        });
        let cfg = ClusterConfig {
            self_node: SelfNodeConfig {
                id: "node-1".into(),
                ..SelfNodeConfig::default()
            },
            health_interval_ms: 60_000,
            remote_shards: vec![RemoteShardConfig {
                id: "node-2".into(),
                primary: NodeEndpoint {
                    id: "node-2".into(),
                    address: "127.0.0.1:9002".into(),
                    auth: NodeAuth::default(),
                    tls: NodeTls::default(),
                    weight: 1,
                    max_disk_usage_percent: 90,
                    timeout_ms: 5_000,
                },
                replicas: Vec::new(),
            }],
            ..ClusterConfig::default()
        };
        let coord = NodeCoordinator::start(
            cfg,
            "0.1.44",
            Arc::clone(&transport) as Arc<dyn NodeTransport>,
            Arc::new(StubDisk),
            Arc::new(|_, _| {}),
        );
        coord.probe_all_nodes();

        let mut local = FailingStage0Local;
        let err = coord
            .run_distributed_dag_stream(&mut local, "default", "SELECT 1 / 0", &[], &[])
            .err()
            .expect("local scatter error must fail the DAG");
        assert_eq!(err.error_code(), ErrorCode::InvalidArgument);
        assert!(
            *aborted.0.lock().unwrap(),
            "remote wave must be aborted before joining"
        );
        assert_eq!(
            coord.live_remote_workers().unwrap().len(),
            1,
            "healthy worker cancelled by abort must stay online"
        );

        // Reset and verify the `EXPLAIN ANALYZE` DAG path aborts early as well.
        *aborted.0.lock().unwrap() = false;
        let err = coord
            .run_explain_analyze_dag(&mut local, "default", "SELECT 1 / 0", &[], &[])
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidArgument);
        assert!(*aborted.0.lock().unwrap());
        assert_eq!(coord.live_remote_workers().unwrap().len(), 1);
    }
}
