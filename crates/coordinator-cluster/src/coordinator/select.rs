/*!
 * Distributed `SELECT` execution: Level-1 scatter/merge streaming, Level-1.5 DAG/shuffle
 * handoff, Level-2 [`DistributedTableProvider`] fallback, `UNION ALL` routing,
 * `s3Cluster`/`r2Cluster` parallel object reads, and per-shard replica read fallback.
 */

use super::dtx::{ErrorMergedStream, ensure_remotes_enlisted};
use super::health::{is_member_known_offline, offline_error, ordered_shard_candidates};
use super::{ClusterLogHook, ClusterLogLevel, NodeCoordinator};
use crate::dag_executor::{DistributedExecutionMode, DistributedGroupByMode};
use crate::distributed_table::{ClusterTableProvider, ShardStreamOpener};
use crate::dtx::DistributedTxManager;
use crate::gather::RemoteStreamSource;
use crate::merge::MergePlan;
use crate::router::UnionAllBranch;
use crate::topology::{
    ClusterConfig, NodeEndpoint, OnNodeError, RemoteMember, RemoteShard, TopologySnapshot,
};
use crate::transport::{
    LocalBlockStream, LocalExecutor, MultiShardStream, NodeTransport, RemoteResultStream,
    ShardFallbackRequest, StreamShardEvent, collect_local_stream, is_missing_object_error,
    is_transport_error,
};
use coordinator_replication::ReadPreference;
use coordinator_sql::{Setting, Statement};
use coordinator_storage::DistributedTableProvider;
use coordinator_types::{Error, ErrorCode, QueryResult};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/** Lightweight `Send + Sync` handle used by [`ClusterTableProvider`] to open shard streams. */
pub(super) struct CoordinatorShardOpener {
    /** Pinned point-in-time topology snapshot so parallel morsel indices stay consistent. */
    pub(super) snapshot: Arc<TopologySnapshot>,
    pub(super) config: ClusterConfig,
    pub(super) transport: Arc<dyn NodeTransport>,
    pub(super) dtx_manager: Arc<DistributedTxManager>,
    pub(super) log_hook: ClusterLogHook,
    pub(crate) read_rr: Arc<AtomicUsize>,
    /** Active distributed transaction ID, if executing inside `BEGIN ... COMMIT`. */
    pub(super) gtx_id: Option<u128>,
    /** Optional end-user RBAC identity forwarded to remote shards. */
    pub(super) identity: Option<coordinator_types::ExecutionIdentity>,
}

impl ShardStreamOpener for CoordinatorShardOpener {
    fn shard_count(&self) -> usize {
        self.snapshot.remote_shards.len()
    }

    fn open_shard_stream(
        &self,
        shard_index: usize,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Option<Box<dyn RemoteResultStream>>, Error> {
        let Some(shard) = self.snapshot.remote_shards.get(shard_index) else {
            return Ok(None);
        };
        if let Some(gtx_id) = self.gtx_id {
            ensure_remotes_enlisted(
                &self.dtx_manager,
                &self.transport,
                &self.log_hook,
                gtx_id,
                std::slice::from_ref(&shard.primary),
                current_db,
            )?;
            match self.transport.tx_query_stream_with_identity(
                &shard.primary.endpoint,
                gtx_id,
                current_db,
                sql,
                settings,
                self.identity.as_ref(),
            ) {
                Ok(stream) => return Ok(Some(stream)),
                Err(err) if is_missing_object_error(&err) => return Ok(None),
                Err(err) => return Err(err),
            }
        }
        open_shard_stream_with_replica_fallback(
            &self.config,
            &*self.transport,
            &self.log_hook,
            &self.read_rr,
            shard,
            current_db,
            sql,
            settings,
            self.identity.as_ref(),
        )
    }

    fn open_merged_stream(
        self: Arc<Self>,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Box<dyn MultiShardStream> {
        let snap = &self.snapshot;
        if let Some(gtx_id) = self.gtx_id {
            let primaries: Vec<Arc<RemoteMember>> = snap
                .remote_shards
                .iter()
                .map(|s| Arc::clone(&s.primary))
                .collect();
            if let Err(err) = ensure_remotes_enlisted(
                &self.dtx_manager,
                &self.transport,
                &self.log_hook,
                gtx_id,
                &primaries,
                current_db,
            ) {
                return Box::new(ErrorMergedStream(Some(err)));
            }
        }
        let mut requests = Vec::with_capacity(snap.remote_shards.len());
        let mut member_lookup: std::collections::HashMap<String, Arc<RemoteMember>> =
            std::collections::HashMap::new();
        for shard in &snap.remote_shards {
            let mut active_endpoints = Vec::new();
            if self.gtx_id.is_some() {
                // Inside a distributed transaction, reads MUST target the enlisted primary
                // so uncommitted writes on that shard are immediately visible.
                member_lookup.insert(
                    shard.primary.endpoint.id.clone(),
                    Arc::clone(&shard.primary),
                );
                active_endpoints.push(shard.primary.endpoint.clone());
            } else {
                let candidates = ordered_shard_candidates(&self.config, &self.read_rr, shard);
                for member in candidates {
                    if is_member_known_offline(&self.config, member) {
                        (self.log_hook)(
                            ClusterLogLevel::Debug,
                            &format!(
                                "Shard '{}': skipping known-offline {} '{}' for distributed scan",
                                shard.id,
                                member.role.as_str(),
                                member.endpoint.id
                            ),
                        );
                        continue;
                    }
                    member_lookup.insert(member.endpoint.id.clone(), Arc::clone(member));
                    active_endpoints.push(member.endpoint.clone());
                }
            }
            requests.push(ShardFallbackRequest {
                shard_id: shard.id.clone(),
                primary_id: shard.primary.endpoint.id.clone(),
                candidates: active_endpoints,
                current_db: current_db.to_owned(),
                sql: sql.to_owned(),
                settings: settings.to_vec(),
                gtx_id: self.gtx_id,
                identity: self.identity.clone(),
            });
        }

        let log_hook = Arc::clone(&self.log_hook);
        let members = Arc::new(member_lookup);
        let on_event = Arc::new(move |event: StreamShardEvent| match event {
            StreamShardEvent::UsedReplica {
                shard_id,
                primary_id,
                replica_id,
            } => {
                (log_hook)(
                    ClusterLogLevel::Warning,
                    &format!(
                        "Shard '{shard_id}': primary '{primary_id}' unavailable; served distributed scan from replica '{replica_id}'"
                    ),
                );
            }
            StreamShardEvent::MissingObject {
                shard_id,
                member_id,
                error,
            } => {
                let role = members.get(&member_id).map_or("node", |m| m.role.as_str());
                (log_hook)(
                    ClusterLogLevel::Debug,
                    &format!(
                        "Shard '{shard_id}': {role} '{member_id}' does not have table yet (skipped): {error}"
                    ),
                );
            }
            StreamShardEvent::OpenFailed {
                shard_id,
                member_id,
                error,
            } => {
                let role = if let Some(member) = members.get(&member_id) {
                    if is_transport_error(&error) {
                        member.mark_offline(error.message().to_owned());
                    }
                    member.role.as_str()
                } else {
                    "node"
                };
                (log_hook)(
                    ClusterLogLevel::Warning,
                    &format!(
                        "Shard '{shard_id}': distributed scan on {role} '{member_id}' failed: {error}"
                    ),
                );
            }
            StreamShardEvent::MidStreamFailed {
                shard_id,
                member_id,
                error,
            } => {
                if let Some(member) = members.get(&member_id)
                    && is_transport_error(&error)
                {
                    member.mark_offline(error.message().to_owned());
                }
                (log_hook)(
                    ClusterLogLevel::Warning,
                    &format!(
                        "Shard '{shard_id}': remote stream on '{member_id}' failed mid-stream: {error}"
                    ),
                );
            }
        });

        Arc::clone(&self.transport).open_merged_stream(requests, self.on_node_error(), on_event)
    }

    fn on_node_error(&self) -> OnNodeError {
        if self.gtx_id.is_some() {
            OnNodeError::Fail
        } else {
            self.config.on_node_error
        }
    }

    fn warn(&self, message: &str) {
        (self.log_hook)(ClusterLogLevel::Warning, message);
    }
}

impl NodeCoordinator {
    /**
     * Build a statement-scoped [`DistributedTableProvider`] bound to this cluster's shard
     * topology, replica fallback rules, and streaming transport.
     */
    pub fn distributed_table_provider(
        &self,
        current_db: &str,
        settings: &[Setting],
    ) -> Arc<dyn DistributedTableProvider> {
        self.distributed_table_provider_for_tx_with_identity(current_db, settings, None, None)
    }

    /** Identity-aware variant of [`Self::distributed_table_provider`] enforcing RLS on remote shards. */
    pub fn distributed_table_provider_with_identity(
        &self,
        current_db: &str,
        settings: &[Setting],
        identity: Option<coordinator_types::ExecutionIdentity>,
    ) -> Arc<dyn DistributedTableProvider> {
        self.distributed_table_provider_for_tx_with_identity(current_db, settings, None, identity)
    }

    /** Transaction-aware variant of [`Self::distributed_table_provider`]. */
    pub(crate) fn distributed_table_provider_for_tx_with_identity(
        &self,
        current_db: &str,
        settings: &[Setting],
        gtx_id: Option<u128>,
        identity: Option<coordinator_types::ExecutionIdentity>,
    ) -> Arc<dyn DistributedTableProvider> {
        let snapshot = gtx_id
            .and_then(|gtx| self.dtx_manager.get(gtx))
            .map(|rec| rec.topology)
            .unwrap_or_else(|| self.topology.snapshot());
        let opener = Arc::new(CoordinatorShardOpener {
            snapshot,
            config: self.config.clone(),
            transport: Arc::clone(&self.transport),
            dtx_manager: Arc::clone(&self.dtx_manager),
            log_hook: Arc::clone(&self.log_hook),
            read_rr: Arc::clone(&self.read_rr),
            gtx_id,
            identity,
        });
        Arc::new(ClusterTableProvider::new(
            opener,
            current_db.to_owned(),
            settings.to_vec(),
        ))
    }

    pub(crate) fn run_level2_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        current_db: &str,
        stmt_sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        self.run_select_distributed_stream(local, current_db, stmt_sql, settings)
    }

    /** Execute a Level-2 distributed `SELECT` via the coordinator's vectorized engine. */
    pub(super) fn run_select_distributed(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let provider = self.distributed_table_provider_for_tx_with_identity(
            current_db,
            settings,
            local.active_dtx_id(),
            local.execution_identity(),
        );
        local.query_distributed(sql, settings, provider)
    }

    /** Execute a Level-2 distributed `SELECT` as a columnar stream via `DistributedTableProvider`. */
    pub(super) fn run_select_distributed_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        let provider = self.distributed_table_provider_for_tx_with_identity(
            current_db,
            settings,
            local.active_dtx_id(),
            local.execution_identity(),
        );
        local.query_distributed_stream(sql, settings, provider)
    }

    /**
     * Execute `SELECT ... FROM s3Cluster/r2Cluster(...)` across all live shards:
     * list matched remote objects once on the coordinator, partition them by byte size across
     * shards, rewrite each shard's query to scan only its assigned keys, and merge partial
     * streams via [`MergePlan`].
     */
    pub(super) fn run_select_object_cluster_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        current_db: &str,
        call: &crate::object_cluster::ObjectClusterCall,
        select: &coordinator_sql::Select,
        original_sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        use crate::object_cluster::{
            ClusterObjectScatterState, balance_keys_by_size, format_shard_select,
            rewrite_select_for_shard,
        };

        if call.cluster_name != "default" {
            return Err(Error::new(
                ErrorCode::ClusterDoesntExist,
                format!("Requested cluster '{}' not found", call.cluster_name),
            ));
        }
        let mut _state = ClusterObjectScatterState::ListingObjects;
        let snap = self.topology.snapshot();
        if snap.remote_shards.is_empty() {
            return local.query_local_stream(original_sql, settings);
        }

        let objects = local.list_cluster_object_keys(call.kind, &call.fn_args)?;
        if objects.len() <= 1 {
            return local.query_local_stream(original_sql, settings);
        }
        // Only distribute when `MergePlan` can merge partial shard results cleanly; otherwise
        // fall back to local multi-threaded `TableFunctionMorsels` execution.
        let Some(merge_plan) = MergePlan::try_plan(select)? else {
            return local.query_local_stream(original_sql, settings);
        };
        let node_ast = coordinator_sql::parse(&merge_plan.node_sql)
            .ok()
            .and_then(|mut ast| match ast.statements.pop() {
                Some(Statement::Select(sel)) => Some(*sel),
                _ => None,
            });
        let Some(node_select) = node_ast else {
            return local.query_local_stream(original_sql, settings);
        };

        let mut live_shards = Vec::new();
        for shard in &snap.remote_shards {
            let candidates: Vec<NodeEndpoint> =
                ordered_shard_candidates(&self.config, &self.read_rr, shard)
                    .into_iter()
                    .filter(|m| !self.should_skip_known_offline(m))
                    .map(|m| m.endpoint.clone())
                    .collect();
            if !candidates.is_empty() {
                live_shards.push((
                    shard.id.clone(),
                    shard.primary.endpoint.id.clone(),
                    candidates,
                ));
            }
        }
        if live_shards.is_empty() {
            return local.query_local_stream(original_sql, settings);
        }

        let bins = balance_keys_by_size(&objects, 1 + live_shards.len());
        let Some(local_rewritten) = rewrite_select_for_shard(&node_select, call.kind, &bins[0])
        else {
            return local.query_local_stream(original_sql, settings);
        };
        let local_sql = format_shard_select(&local_rewritten);

        let mut requests = Vec::new();
        for (idx, (shard_id, primary_id, candidates)) in live_shards.into_iter().enumerate() {
            let shard_keys = &bins[idx + 1];
            if shard_keys.is_empty() {
                continue;
            }
            let Some(rewritten) = rewrite_select_for_shard(&node_select, call.kind, shard_keys)
            else {
                return local.query_local_stream(original_sql, settings);
            };
            requests.push(ShardFallbackRequest {
                shard_id,
                primary_id,
                candidates,
                current_db: current_db.to_owned(),
                sql: format_shard_select(&rewritten),
                settings: settings.to_vec(),
                gtx_id: None,
                identity: local.execution_identity(),
            });
        }

        _state = ClusterObjectScatterState::DispatchingShards {
            active_shards: 1 + requests.len(),
        };
        let outcomes = Arc::clone(&self.transport).open_query_fallback_streams(requests);
        let mut streams: Vec<Box<dyn LocalBlockStream + 'a>> =
            Vec::with_capacity(1 + outcomes.len());
        for outcome in outcomes {
            match outcome.result {
                Ok(Some(stream)) => streams.push(Box::new(RemoteStreamSource::new(
                    stream,
                    self.config.on_node_error,
                    None,
                ))),
                Ok(None) => {}
                Err(err) => {
                    _state = ClusterObjectScatterState::Aborted;
                    return Err(err);
                }
            }
        }
        streams.push(local.query_local_stream(&local_sql, settings)?);
        _state = ClusterObjectScatterState::StreamingResults;
        let merged = merge_plan.merge_streams(streams, 0)?;
        _state = ClusterObjectScatterState::Completed;
        Ok(merged)
    }

    /**
     * Stream a Level-1 `UNION ALL` query without materializing arm rows in coordinator RAM.
     *
     * Single-arm plans stream directly through Level 1; multi-arm plans stream natively
     * through `BlockUnionCursor` over `DistributedTableProvider` (which handles both
     * matching and supertype-coerced schemas in O(1) memory).
     */
    pub(super) fn run_select_union_all_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        current_db: &str,
        full_sql: &str,
        branches: &[UnionAllBranch],
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        if branches.len() == 1 {
            return match &branches[0] {
                UnionAllBranch::Local(arm_sql) => local.query_local_stream(arm_sql, settings),
                UnionAllBranch::Scatter(plan) => {
                    self.run_select_scatter_stream(local, current_db, plan, settings)
                }
            };
        }
        self.run_select_distributed_stream(local, current_db, full_sql, settings)
    }

    /**
     * Execute a Level-1 `UNION ALL` fast path across arms. If arm output types differ (so
     * SQL supertype coercion is needed), falls back cleanly to Level-2 `SelectDistributed`.
     */
    pub(super) fn run_select_union_all(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        full_sql: &str,
        branches: &[UnionAllBranch],
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let mut results = Vec::with_capacity(branches.len());
        for branch in branches {
            let res = match branch {
                UnionAllBranch::Local(arm_sql) => local.query_local(arm_sql, settings)?,
                UnionAllBranch::Scatter(plan) => {
                    let stream =
                        self.run_select_scatter_stream(local, current_db, plan, settings)?;
                    collect_local_stream(stream)?
                }
            };
            results.push(res);
        }
        let Some(first) = results.first() else {
            return Ok(QueryResult {
                columns: Vec::new(),
                types: Vec::new(),
                rows: Vec::new(),
            });
        };
        let expected_types = &first.types;
        if results.iter().skip(1).any(|r| &r.types != expected_types) {
            // Heterogeneous arm types require SQL supertype casting handled by Level 2.
            return self.run_select_distributed(local, current_db, full_sql, settings);
        }
        let mut iter = results.into_iter();
        let mut combined = iter.next().expect("non-empty branches");
        for arm in iter {
            combined.rows.extend(arm.rows);
        }
        Ok(combined)
    }

    /**
     * Stream `plan.node_sql` from the local node and every live remote shard in parallel
     * without collecting `Vec<QueryResult>` in coordinator RAM.
     *
     * Non-`DISTINCT` row plans stream through `GatherStream` (O(1) unsorted or O(K)
     * k-way sorted merge with early `LIMIT` cancellation); `DISTINCT` and `Aggregate`
     * plans accumulate one block at a time under a `coordinator_memory::Reservation`.
     */
    fn run_select_scatter_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        current_db: &str,
        plan: &MergePlan,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        let mut fatal_err: Option<Error> = None;

        struct ShardMeta<'b> {
            shard: &'b RemoteShard,
            members: Vec<Arc<RemoteMember>>,
            skipped_err: Option<Error>,
        }

        let active_gtx = local.active_dtx_id();
        let snap = if let Some(gtx) = active_gtx {
            let rec = self.dtx_manager.get(gtx).ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidTransactionState,
                    "Active distributed transaction no longer exists.",
                )
            })?;
            let primaries = rec.pinned_remote_primaries();
            self.ensure_remotes_enlisted_many(gtx, &primaries, current_db)?;
            rec.topology
        } else {
            self.topology.snapshot()
        };
        let mut requests = Vec::with_capacity(snap.remote_shards.len());
        let mut shard_meta: Vec<ShardMeta<'_>> = Vec::with_capacity(snap.remote_shards.len());

        for shard in &snap.remote_shards {
            let mut active_members = Vec::new();
            let mut active_endpoints = Vec::new();
            let mut skipped_err: Option<Error> = None;
            if active_gtx.is_some() {
                // Inside a distributed transaction, always read from the enlisted primary.
                active_endpoints.push(shard.primary.endpoint.clone());
                active_members.push(Arc::clone(&shard.primary));
            } else {
                let candidates = ordered_shard_candidates(&self.config, &self.read_rr, shard);
                for member in candidates {
                    if self.should_skip_known_offline(member) {
                        self.log(
                            ClusterLogLevel::Debug,
                            &format!(
                                "Shard '{}': skipping known-offline {} '{}'",
                                shard.id,
                                member.role.as_str(),
                                member.endpoint.id
                            ),
                        );
                        skipped_err.get_or_insert_with(|| offline_error(member));
                        continue;
                    }
                    active_endpoints.push(member.endpoint.clone());
                    active_members.push(Arc::clone(member));
                }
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
            requests.push(ShardFallbackRequest {
                shard_id: shard.id.clone(),
                primary_id: shard.primary.endpoint.id.clone(),
                candidates: active_endpoints,
                current_db: current_db.to_owned(),
                sql: plan.node_sql.clone(),
                settings: settings.to_vec(),
                gtx_id: active_gtx,
                identity: local.execution_identity(),
            });
            shard_meta.push(ShardMeta {
                shard,
                members: active_members,
                skipped_err,
            });
        }

        let outcomes = Arc::clone(&self.transport).open_query_fallback_streams(requests);
        let mut remote_streams: Vec<Box<dyn LocalBlockStream + 'a>> =
            Vec::with_capacity(outcomes.len());

        for (
            ShardMeta {
                shard,
                members,
                skipped_err,
            },
            outcome,
        ) in shard_meta.into_iter().zip(outcomes)
        {
            for (failed_id, err) in &outcome.failed {
                if let Some(member) = members.iter().find(|m| m.endpoint.id == *failed_id) {
                    if is_transport_error(err) {
                        self.mark_remote_offline(member, err);
                    }
                    self.log(
                        ClusterLogLevel::Warning,
                        &format!(
                            "Shard '{}': SELECT on {} '{}' failed: {err}",
                            shard.id,
                            member.role.as_str(),
                            member.endpoint.id
                        ),
                    );
                }
            }
            match outcome.result {
                Ok(Some(stream)) => {
                    let answered_member = outcome
                        .answered_id
                        .as_ref()
                        .and_then(|id| members.iter().find(|m| m.endpoint.id == *id))
                        .cloned();
                    if let Some(idx) = outcome.answered_index
                        && (idx > 0 || skipped_err.is_some())
                        && let Some(id) = &outcome.answered_id
                        && id != &shard.primary.endpoint.id
                    {
                        self.log(
                            ClusterLogLevel::Warning,
                            &format!(
                                "Shard '{}': primary '{}' unavailable; served SELECT from replica '{id}'",
                                shard.id, shard.primary.endpoint.id
                            ),
                        );
                    }
                    let transport = Arc::clone(&self.transport);
                    let log_hook = Arc::clone(&self.log_hook);
                    let shard_id = shard.id.clone();
                    let cb: Box<dyn FnMut(&Error) + Send> = Box::new(move |err: &Error| {
                        if let Some(member) = &answered_member {
                            if is_transport_error(err) {
                                member.mark_offline(err.message().to_owned());
                                transport.on_node_offline(&member.endpoint.id);
                            }
                            log_hook(
                                ClusterLogLevel::Warning,
                                &format!(
                                    "Shard '{shard_id}': mid-stream failure on '{}': {err}",
                                    member.endpoint.id
                                ),
                            );
                        }
                    });
                    let effective_on_error = if active_gtx.is_some() {
                        OnNodeError::Fail
                    } else {
                        self.config.on_node_error
                    };
                    remote_streams.push(Box::new(RemoteStreamSource::new(
                        stream,
                        effective_on_error,
                        Some(cb),
                    )));
                }
                Ok(None) => {
                    if let Some(id) = &outcome.answered_id
                        && let Some(member) = members.iter().find(|m| m.endpoint.id == *id)
                    {
                        self.log(
                            ClusterLogLevel::Debug,
                            &format!(
                                "Shard '{}': {} '{}' does not have table yet (skipped)",
                                shard.id,
                                member.role.as_str(),
                                member.endpoint.id
                            ),
                        );
                    }
                }
                Err(err) => {
                    if (!is_transport_error(&err)
                        || active_gtx.is_some()
                        || self.config.on_node_error == OnNodeError::Fail)
                        && fatal_err.is_none()
                    {
                        fatal_err = Some(err);
                    }
                }
            }
        }

        if let Some(err) = fatal_err {
            return Err(err);
        }

        let local_stream = local.query_local_stream(&plan.node_sql, settings)?;
        let mut all_streams: Vec<Box<dyn LocalBlockStream + 'a>> =
            Vec::with_capacity(1 + remote_streams.len());
        all_streams.push(local_stream);
        all_streams.extend(remote_streams);
        plan.merge_streams(all_streams, 0)
    }

    /** Route a Level-1 `SelectScatter` candidate as a columnar stream (honoring DAG/coordinator overrides). */
    pub(super) fn run_select_scatter_or_shuffle_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        current_db: &str,
        stmt: &coordinator_sql::Statement,
        stmt_sql: &str,
        plan: &MergePlan,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        if let coordinator_sql::Statement::Select(select) = stmt {
            let eff = self.effective_settings(local, settings, &select.settings);
            let is_grouped_query = matches!(
                &select.body,
                coordinator_sql::SelectBody::Select(coordinator_sql::SelectCore::Query {
                    group_by,
                    distinct,
                    limit_by,
                    ..
                }) if !group_by.is_empty()
                    || !matches!(distinct, coordinator_sql::Distinct::All)
                    || limit_by.is_some()
            );
            if eff.execution_mode == DistributedExecutionMode::Coordinator
                || (eff.group_by_mode == DistributedGroupByMode::Coordinator && is_grouped_query)
            {
                return self.run_select_distributed_stream(local, current_db, stmt_sql, settings);
            }
            if self.transport.supports_shuffle()
                && (eff.execution_mode == DistributedExecutionMode::Dag
                    || eff.group_by_mode == DistributedGroupByMode::Shuffle)
            {
                return self.run_distributed_dag_stream(
                    local,
                    current_db,
                    stmt_sql,
                    settings,
                    &select.settings,
                );
            }
        }
        self.run_select_scatter_stream(local, current_db, plan, settings)
    }

    /** Route a `SelectDistributed` candidate through the unified multi-stage DAG engine. */
    pub(super) fn run_select_distributed_or_shuffle_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        current_db: &str,
        stmt: &coordinator_sql::Statement,
        stmt_sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        if let coordinator_sql::Statement::Select(select) = stmt {
            return self.run_distributed_dag_stream(
                local,
                current_db,
                stmt_sql,
                settings,
                &select.settings,
            );
        }
        self.run_select_distributed_stream(local, current_db, stmt_sql, settings)
    }
}

/**
 * Open a streaming query on one remote shard, trying candidates according to
 * `config.replication.read_preference` and automatically falling back on offline or
 * transport errors.
 */
#[allow(clippy::too_many_arguments)]
fn open_shard_stream_with_replica_fallback(
    config: &ClusterConfig,
    transport: &dyn NodeTransport,
    log_hook: &ClusterLogHook,
    read_rr: &AtomicUsize,
    shard: &RemoteShard,
    current_db: &str,
    sql: &str,
    settings: &[Setting],
    identity: Option<&coordinator_types::ExecutionIdentity>,
) -> Result<Option<Box<dyn RemoteResultStream>>, Error> {
    let max_lag = config.replication.max_replication_lag_ms;
    let replica_fresh = |rep: &Arc<RemoteMember>| -> bool {
        let h = rep.health();
        if h.probed && !h.alive {
            return false;
        }
        if max_lag > 0 && h.probed && h.lag_ms > max_lag {
            return false;
        }
        if h.replication_state == "bootstrapping" || h.replication_state == "fenced" {
            return false;
        }
        true
    };

    let mut candidates: Vec<&Arc<RemoteMember>> = Vec::with_capacity(1 + shard.replicas.len());
    match config.replication.read_preference {
        ReadPreference::PrimaryFirst => {
            candidates.push(&shard.primary);
            for rep in &shard.replicas {
                if replica_fresh(rep) {
                    candidates.push(rep);
                }
            }
            if config.replication.allow_stale_fallback {
                for rep in &shard.replicas {
                    if !candidates.iter().any(|c| Arc::ptr_eq(c, rep)) {
                        candidates.push(rep);
                    }
                }
            }
        }
        ReadPreference::PreferReplica => {
            for rep in &shard.replicas {
                if replica_fresh(rep) {
                    candidates.push(rep);
                }
            }
            candidates.push(&shard.primary);
            if config.replication.allow_stale_fallback {
                for rep in &shard.replicas {
                    if !candidates.iter().any(|c| Arc::ptr_eq(c, rep)) {
                        candidates.push(rep);
                    }
                }
            }
        }
        ReadPreference::RoundRobin => {
            let mut pool: Vec<&Arc<RemoteMember>> = Vec::with_capacity(1 + shard.replicas.len());
            pool.push(&shard.primary);
            for rep in &shard.replicas {
                if replica_fresh(rep) {
                    pool.push(rep);
                }
            }
            let start = read_rr.fetch_add(1, Ordering::Relaxed) % pool.len();
            for offset in 0..pool.len() {
                candidates.push(pool[(start + offset) % pool.len()]);
            }
            if config.replication.allow_stale_fallback {
                for rep in &shard.replicas {
                    if !candidates.iter().any(|c| Arc::ptr_eq(c, rep)) {
                        candidates.push(rep);
                    }
                }
            }
        }
    }

    let mut last_err: Option<Error> = None;
    for (idx, member) in candidates.iter().enumerate() {
        let h = member.health();
        let skip_known_offline = h.probed
            && !h.alive
            && h.last_checked.is_some_and(|last| {
                last.elapsed() < Duration::from_millis(config.health_interval_ms)
            });
        if skip_known_offline {
            (log_hook)(
                ClusterLogLevel::Debug,
                &format!(
                    "Shard '{}': skipping known-offline {} '{}' for distributed scan",
                    shard.id,
                    member.role.as_str(),
                    member.endpoint.id
                ),
            );
            last_err.get_or_insert_with(|| offline_error(member));
            continue;
        }

        match transport.query_stream_with_identity(
            &member.endpoint,
            current_db,
            sql,
            settings,
            identity,
        ) {
            Ok(stream) => {
                if idx > 0 {
                    (log_hook)(
                        ClusterLogLevel::Warning,
                        &format!(
                            "Shard '{}': primary '{}' unavailable; served distributed scan from replica '{}'",
                            shard.id, shard.primary.endpoint.id, member.endpoint.id
                        ),
                    );
                }
                return Ok(Some(stream));
            }
            Err(err) if is_missing_object_error(&err) => {
                (log_hook)(
                    ClusterLogLevel::Debug,
                    &format!(
                        "Shard '{}': {} '{}' does not have table yet (skipped): {err}",
                        shard.id,
                        member.role.as_str(),
                        member.endpoint.id
                    ),
                );
                return Ok(None);
            }
            Err(err) => {
                if !is_transport_error(&err) {
                    return Err(err);
                }
                member.mark_offline(err.message().to_owned());
                transport.on_node_offline(&member.endpoint.id);
                (log_hook)(
                    ClusterLogLevel::Warning,
                    &format!(
                        "Shard '{}': distributed scan on {} '{}' failed: {err}",
                        shard.id,
                        member.role.as_str(),
                        member.endpoint.id
                    ),
                );
                last_err = Some(err);
            }
        }
    }

    match config.on_node_error {
        OnNodeError::Skip => Ok(None),
        OnNodeError::Fail => Err(last_err.unwrap_or_else(|| {
            Error::new(
                ErrorCode::IoError,
                format!("all members of shard '{}' are unavailable", shard.id),
            )
        })),
    }
}
