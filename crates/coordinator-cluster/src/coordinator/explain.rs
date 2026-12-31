/*!
 * Distributed `EXPLAIN ANALYZE` profiling across Level-1 scatter/merge, multi-stage
 * `DistributedDag`, distributed search, object-cluster scatter, and Level-2 coordinator
 * fallback paths.
 */

use super::health::{offline_error, ordered_shard_candidates};
use super::select::CoordinatorShardOpener;
use super::{ClusterLogLevel, NodeCoordinator};
use crate::dag_executor::{DistributedExecutionMode, DistributedGroupByMode};
use crate::distributed_table::ClusterTableProvider;
use crate::explain_analyze::{
    DistributedAnalyzeProfile, DistributedStageProfile, MeasuredLocalStream, MeasuredRemoteStream,
    ProfiledShardOpener, ShardStageMetrics, SharedShardCounters, elapsed_ns, ns_to_ms,
};
use crate::gather::RemoteStreamSource;
use crate::merge::MergePlan;
use crate::router::{RoutePlan, UnionAllBranch};
use crate::topology::{OnNodeError, RemoteMember, RemoteShard};
use crate::transport::{
    LocalBlockStream, LocalExecutor, RemoteResultStream, ShardFallbackRequest, is_transport_error,
};
use coordinator_sql::{ExplainOptions, Setting, Statement};
use coordinator_storage::DistributedTableProvider;
use coordinator_types::{Error, ErrorCode, QueryResult};
use std::sync::Arc;
use std::time::Instant;

impl NodeCoordinator {
    /**
     * Execute `EXPLAIN ANALYZE` on a distributed statement through the real distributed
     * execution path (Level-1 scatter-merge, multi-stage `DistributedDag`, or Level-2
     * coordinator fallback), drain and discard rows, and format real distributed telemetry.
     */
    #[allow(clippy::too_many_arguments)]
    pub(super) fn run_explain_analyze_distributed(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        options: ExplainOptions,
        inner_sql: &str,
        inner_stmt: &Statement,
        inner_route: &RoutePlan,
        settings: &[Setting],
        select_settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let profile = match inner_route {
            RoutePlan::SelectSearch(plan) => {
                self.run_explain_analyze_search(local, current_db, plan, settings, select_settings)?
            }
            RoutePlan::SelectScatter(plan) => {
                let eff = self.effective_settings(local, settings, select_settings);
                let is_grouped_query = matches!(
                    inner_stmt,
                    Statement::Select(select)
                        if matches!(
                            &select.body,
                            coordinator_sql::SelectBody::Select(
                                coordinator_sql::SelectCore::Query {
                                    group_by,
                                    distinct,
                                    limit_by,
                                    ..
                                }
                            ) if !group_by.is_empty()
                                || !matches!(distinct, coordinator_sql::Distinct::All)
                                || limit_by.is_some()
                        )
                );
                if eff.execution_mode == DistributedExecutionMode::Coordinator
                    || (eff.group_by_mode == DistributedGroupByMode::Coordinator
                        && is_grouped_query)
                {
                    self.run_explain_analyze_coordinator(local, current_db, inner_sql, settings)?
                } else if self.transport.supports_shuffle()
                    && (eff.execution_mode == DistributedExecutionMode::Dag
                        || eff.group_by_mode == DistributedGroupByMode::Shuffle)
                {
                    self.run_explain_analyze_dag(
                        local,
                        current_db,
                        inner_sql,
                        settings,
                        select_settings,
                    )?
                } else {
                    self.run_explain_analyze_level1(local, current_db, plan, settings)?
                }
            }
            RoutePlan::SelectUnionAll(branches) => {
                if branches.len() == 1 {
                    match &branches[0] {
                        UnionAllBranch::Scatter(plan) => {
                            self.run_explain_analyze_level1(local, current_db, plan, settings)?
                        }
                        UnionAllBranch::Local(arm_sql) => self.run_explain_analyze_coordinator(
                            local, current_db, arm_sql, settings,
                        )?,
                    }
                } else {
                    self.run_explain_analyze_coordinator(local, current_db, inner_sql, settings)?
                }
            }
            RoutePlan::SelectDistributed { allow_dag } => {
                if *allow_dag && matches!(inner_stmt, Statement::Select(_)) {
                    self.run_explain_analyze_dag(
                        local,
                        current_db,
                        inner_sql,
                        settings,
                        select_settings,
                    )?
                } else {
                    self.run_explain_analyze_coordinator(local, current_db, inner_sql, settings)?
                }
            }
            RoutePlan::SelectObjectCluster { call, select } => {
                let exec_start = Instant::now();
                let mut stream = self.run_select_object_cluster_stream(
                    local, current_db, call, select, inner_sql, settings,
                )?;
                let output_columns = stream.columns().to_vec();
                let mut output_rows = 0u64;
                while let Some(block) = stream.next_block()? {
                    output_rows = output_rows.saturating_add(block.rows() as u64);
                }
                let exec_ms = ns_to_ms(elapsed_ns(exec_start));
                let local_id = self.topology.snapshot().self_config.id.clone();
                let stage = DistributedStageProfile::new(
                    0,
                    0,
                    "AllShards",
                    "Gather",
                    "ObjectClusterScatter -> Merge",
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
                DistributedAnalyzeProfile {
                    execution_mode: "distributed_level1",
                    planning_ms: 0.0,
                    execution_ms: exec_ms,
                    output_rows,
                    output_columns,
                    plan_fingerprint: None,
                    stages: vec![stage],
                    search_metrics: None,
                }
            }
            RoutePlan::DmlBroadcast
            | RoutePlan::InsertValues { .. }
            | RoutePlan::InsertSelect { .. }
            | RoutePlan::InsertFunctionDistributed
            | RoutePlan::LocalWithDistributedReads
            | RoutePlan::InsertObjectCluster { .. } => {
                let exec_start = Instant::now();
                let res = self.execute_query(local, inner_sql, settings)?;
                let exec_ms = ns_to_ms(elapsed_ns(exec_start));
                let output_rows = res.rows.len() as u64;
                let local_id = self.topology.snapshot().self_config.id.clone();
                let stage = DistributedStageProfile::new(
                    0,
                    0,
                    "CoordinatorOnly",
                    "Gather",
                    format!(
                        "DistributedDML({})",
                        coordinator_sql::query_kind(inner_stmt)
                    ),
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
                DistributedAnalyzeProfile {
                    execution_mode: "distributed_coordinator",
                    planning_ms: 0.0,
                    execution_ms: exec_ms,
                    output_rows,
                    output_columns: res.columns,
                    plan_fingerprint: None,
                    stages: vec![stage],
                    search_metrics: None,
                }
            }
            _ => self.run_explain_analyze_coordinator(local, current_db, inner_sql, settings)?,
        };
        Ok(profile.into_query_result(options.format))
    }

    /**
     * Execute a Level-1 scatter-merge query with per-shard latency, row, and wire-byte
     * instrumentation, draining and discarding the final merged stream.
     */
    fn run_explain_analyze_level1(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        plan: &MergePlan,
        settings: &[Setting],
    ) -> Result<DistributedAnalyzeProfile, Error> {
        let planning_start = Instant::now();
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
        let local_id = snap.self_config.id.clone();
        let mut requests = Vec::with_capacity(snap.remote_shards.len());
        let mut shard_meta: Vec<ShardMeta<'_>> = Vec::with_capacity(snap.remote_shards.len());

        for shard in &snap.remote_shards {
            let mut active_members = Vec::new();
            let mut active_endpoints = Vec::new();
            let mut skipped_err: Option<Error> = None;
            if active_gtx.is_some() {
                active_endpoints.push(shard.primary.endpoint.clone());
                active_members.push(Arc::clone(&shard.primary));
            } else {
                let candidates = ordered_shard_candidates(&self.config, &self.read_rr, shard);
                for member in candidates {
                    if self.should_skip_known_offline(member) {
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
        let planning_ms = ns_to_ms(elapsed_ns(planning_start));

        let exec_start = Instant::now();
        let outcomes = Arc::clone(&self.transport).open_query_fallback_streams_timed(requests);
        let mut remote_streams: Vec<Box<dyn LocalBlockStream>> = Vec::with_capacity(outcomes.len());
        let mut remote_counters: Vec<Arc<SharedShardCounters>> = Vec::with_capacity(outcomes.len());

        for (
            ShardMeta {
                shard,
                members,
                skipped_err,
            },
            (outcome, open_ns),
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
                    let counters = SharedShardCounters::new(shard.id.clone(), open_ns);
                    remote_counters.push(Arc::clone(&counters));
                    let measured: Box<dyn RemoteResultStream> =
                        Box::new(MeasuredRemoteStream::new(stream, counters));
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
                        measured,
                        effective_on_error,
                        Some(cb),
                    )));
                }
                Ok(None) => {
                    remote_counters.push(SharedShardCounters::new(shard.id.clone(), open_ns));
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

        let local_open_t0 = Instant::now();
        let raw_local_stream = local.query_local_stream(&plan.node_sql, settings)?;
        let local_open_ns = elapsed_ns(local_open_t0);
        let local_counters = SharedShardCounters::new(local_id, local_open_ns);
        let measured_local: Box<dyn LocalBlockStream + '_> = Box::new(MeasuredLocalStream::new(
            raw_local_stream,
            Arc::clone(&local_counters),
        ));

        let mut all_streams: Vec<Box<dyn LocalBlockStream + '_>> =
            Vec::with_capacity(1 + remote_streams.len());
        all_streams.push(measured_local);
        all_streams.extend(remote_streams);

        let mut merged = plan.merge_streams(all_streams, 0)?;
        let output_columns = merged.columns().to_vec();
        let mut output_rows = 0u64;
        while let Some(block) = merged.next_block()? {
            output_rows = output_rows.saturating_add(block.rows() as u64);
        }
        drop(merged);

        let exec_ms = ns_to_ms(elapsed_ns(exec_start));
        let mut shard_metrics = Vec::with_capacity(1 + remote_counters.len());
        shard_metrics.push(local_counters.snapshot());
        for c in &remote_counters {
            shard_metrics.push(c.snapshot());
        }
        let stage_rows: u64 = shard_metrics
            .iter()
            .fold(0u64, |acc, m| acc.saturating_add(m.rows));
        let exchange_bytes: u64 = shard_metrics
            .iter()
            .fold(0u64, |acc, m| acc.saturating_add(m.wire_bytes));
        let stage = DistributedStageProfile::new(
            0,
            0,
            "AllShards",
            "Gather",
            plan.describe_level1(),
            exec_ms,
            stage_rows,
            exchange_bytes,
            shard_metrics,
        );

        Ok(DistributedAnalyzeProfile {
            execution_mode: "distributed_level1",
            planning_ms,
            execution_ms: exec_ms,
            output_rows,
            output_columns,
            plan_fingerprint: None,
            stages: vec![stage],
            search_metrics: None,
        })
    }

    /**
     * Execute a Level-2 `DistributedTableProvider` query with per-remote-shard scan
     * instrumentation, draining and discarding the output stream.
     */
    pub(crate) fn run_explain_analyze_coordinator(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<DistributedAnalyzeProfile, Error> {
        let planning_start = Instant::now();
        let gtx_id = local.active_dtx_id();
        let snapshot = gtx_id
            .and_then(|gtx| self.dtx_manager.get(gtx))
            .map(|rec| rec.topology)
            .unwrap_or_else(|| self.topology.snapshot());
        let local_id = snapshot.self_config.id.clone();
        let remote_shard_ids: Vec<String> = snapshot
            .remote_shards
            .iter()
            .map(|s| s.id.clone())
            .collect();
        let base_opener = Arc::new(CoordinatorShardOpener {
            snapshot,
            config: self.config.clone(),
            transport: Arc::clone(&self.transport),
            dtx_manager: Arc::clone(&self.dtx_manager),
            log_hook: Arc::clone(&self.log_hook),
            read_rr: Arc::clone(&self.read_rr),
            gtx_id,
            identity: local.execution_identity(),
        });
        let (profiled_opener, shard_counters) =
            ProfiledShardOpener::new(base_opener, remote_shard_ids);
        let provider: Arc<dyn DistributedTableProvider> = Arc::new(ClusterTableProvider::new(
            profiled_opener,
            current_db.to_owned(),
            settings.to_vec(),
        ));
        let planning_ms = ns_to_ms(elapsed_ns(planning_start));

        let exec_start = Instant::now();
        let mut stream = local.query_distributed_stream(sql, settings, provider)?;
        let output_columns = stream.columns().to_vec();
        let mut output_rows = 0u64;
        while let Some(block) = stream.next_block()? {
            output_rows = output_rows.saturating_add(block.rows() as u64);
        }
        drop(stream);
        let exec_ms = ns_to_ms(elapsed_ns(exec_start));

        let mut stages = Vec::with_capacity(2);
        let touched_remotes: Vec<ShardStageMetrics> = shard_counters
            .iter()
            .filter(|c| c.was_touched())
            .map(|c| c.snapshot())
            .collect();
        if !touched_remotes.is_empty() {
            let remote_rows = touched_remotes
                .iter()
                .fold(0u64, |acc, m| acc.saturating_add(m.rows));
            let remote_bytes = touched_remotes
                .iter()
                .fold(0u64, |acc, m| acc.saturating_add(m.wire_bytes));
            let remote_wall_ms = touched_remotes
                .iter()
                .map(|m| m.wall_ms)
                .fold(0.0f64, f64::max);
            stages.push(DistributedStageProfile::new(
                0,
                0,
                "AllShards",
                "Gather",
                "RemoteShardScan",
                remote_wall_ms,
                remote_rows,
                remote_bytes,
                touched_remotes,
            ));
        }
        let coord_stage_id = stages.len() as u16;
        stages.push(DistributedStageProfile::new(
            coord_stage_id,
            coord_stage_id,
            "CoordinatorOnly",
            "Gather",
            "CoordinatorExecution",
            exec_ms,
            output_rows,
            0,
            vec![ShardStageMetrics {
                shard_id: local_id,
                wall_ms: exec_ms,
                rows: output_rows,
                wire_bytes: 0,
            }],
        ));

        Ok(DistributedAnalyzeProfile {
            execution_mode: "distributed_coordinator",
            planning_ms,
            execution_ms: exec_ms,
            output_rows,
            output_columns,
            plan_fingerprint: None,
            stages,
            search_metrics: None,
        })
    }
}
