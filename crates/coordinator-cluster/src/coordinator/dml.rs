/*!
 * Distributed write paths: streaming formatted `INSERT`, `INSERT VALUES`,
 * `INSERT ... SELECT`, `CREATE TABLE ... AS SELECT`, parallel multi-shard DML broadcast
 * (with implicit autocommit 2PC when strict consistency is enabled), and parallel
 * `INSERT INTO FUNCTION s3Cluster/r2Cluster(...)` export.
 */

use super::dtx::is_forbidden_in_dtx;
use super::health::offline_error;
use super::{ClusterLogLevel, MIN_INSERT_BYTES_ESTIMATE, NodeCoordinator, StreamingInsertTarget};
use crate::dag_executor::{DistributedExecutionMode, DistributedGroupByMode, DistributedJoinMode};
use crate::dtx::DistributedTxState;
use crate::placement::InsertCandidate;
use crate::router::{
    CacheInvalidation, RoutePlan, classify_statement_with_udaf, extract_streaming_insert_target,
};
use crate::topology::{NodeEndpoint, OnNodeError, RemoteMember};
use crate::transport::{
    LocalExecutor, RemoteInsertStream, ShardFallbackRequest, is_missing_object_error,
    is_transport_error,
};
use coordinator_fileformat::options::FormatOptions;
use coordinator_output::{FnBatchSource, Format, OwnedBatch, Style, render, schema};
use coordinator_sql::{
    CreateTable, Layout, Select, Setting, Statement, TransactionMode, format_select,
};
use coordinator_types::{Error, ErrorCode, QueryResult};
use std::sync::Arc;

/** Flush threshold per TSV chunk during streaming distributed `INSERT ... SELECT` / `CTAS` (1 MiB). */
const INSERT_STREAM_CHUNK_BYTES: usize = 1024 * 1024;

impl NodeCoordinator {
    /** Select and prepare the destination for a streaming formatted `INSERT`. */
    pub fn begin_streaming_insert(
        &self,
        local: &mut dyn LocalExecutor,
        prefix: &str,
        format: &str,
        settings: &[Setting],
    ) -> Result<StreamingInsertTarget, Error> {
        self.ensure_catalog_caught_up()?;
        if self.topology.snapshot().remote_shards.is_empty() {
            return Ok(StreamingInsertTarget::Local);
        }
        let current_db = local.current_database().to_owned();
        let active_gtx = local.active_dtx_id();
        if let Some(gtx) = active_gtx {
            let rec = self.dtx_manager.get(gtx).ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidTransactionState,
                    "Active distributed transaction no longer exists.",
                )
            })?;
            if rec.state == DistributedTxState::Aborted {
                return Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    "Current transaction is aborted, commands ignored until end of transaction block.",
                ));
            }
            if rec.mode == TransactionMode::ReadOnly {
                self.mark_dtx_aborted(local, gtx);
                return Err(Error::new(
                    ErrorCode::ReadOnly,
                    "Cannot execute write or DDL statement in a read-only transaction.",
                ));
            }
        }
        let target = match extract_streaming_insert_target(prefix, format, &current_db, |name| {
            local.has_temporary_object(name)
        }) {
            Ok(target) => target,
            Err(err) => {
                if let Some(gtx) = active_gtx {
                    self.mark_dtx_aborted(local, gtx);
                }
                return Err(err);
            }
        };
        let Some((stmt, target_db, table)) = target else {
            if let Some(gtx) = active_gtx {
                self.dtx_manager.mark_local_dirty(gtx);
            }
            return Ok(StreamingInsertTarget::Local);
        };
        // Enforce INSERT privilege before routing streaming data to a remote shard.
        if let Err(err) = local.authorize_statement(&stmt) {
            if let Some(gtx) = active_gtx {
                self.mark_dtx_aborted(local, gtx);
            }
            return Err(err);
        }

        let candidates = match self.select_insert_targets() {
            Ok(candidates) => candidates,
            Err(err) => {
                if let Some(gtx) = active_gtx {
                    self.mark_dtx_aborted(local, gtx);
                }
                return Err(err);
            }
        };
        let effective_settings = merge_insert_settings(local.session_insert_settings(), settings);
        let mut create_sql_cache: Option<String> = None;
        let mut last_err: Option<Error> = None;

        for candidate in candidates {
            match candidate {
                InsertCandidate::Local => {
                    if let Some(gtx) = active_gtx {
                        self.dtx_manager.mark_local_dirty(gtx);
                    }
                    return Ok(StreamingInsertTarget::Local);
                }
                InsertCandidate::Remote(member) => {
                    if let Some(gtx) = active_gtx {
                        let Some(pinned) = self
                            .dtx_manager
                            .get(gtx)
                            .and_then(|rec| rec.find_pinned_remote(&member.endpoint.id))
                        else {
                            continue;
                        };
                        if !self.has_metastore()
                            && let Err(err) = self.ensure_schema_on_member(
                                local,
                                &pinned,
                                &target_db,
                                &table,
                                &mut create_sql_cache,
                            )
                        {
                            if is_transport_error(&err) {
                                self.log(
                                    ClusterLogLevel::Warning,
                                    &format!(
                                        "Streaming INSERT schema sync on node '{}' failed (failing over): {err}",
                                        pinned.endpoint.id
                                    ),
                                );
                                last_err = Some(err);
                                continue;
                            }
                            self.mark_dtx_aborted(local, gtx);
                            return Err(err);
                        }
                        if let Err(err) = self.ensure_remote_enlisted(gtx, &pinned, &current_db) {
                            if is_transport_error(&err) {
                                self.log(
                                    ClusterLogLevel::Warning,
                                    &format!(
                                        "Streaming INSERT lazy tx enlistment on node '{}' failed (failing over): {err}",
                                        pinned.endpoint.id
                                    ),
                                );
                                last_err = Some(err);
                                continue;
                            }
                            self.mark_dtx_aborted(local, gtx);
                            return Err(err);
                        }
                        match self.transport.tx_begin_insert_with_identity(
                            &pinned.endpoint,
                            gtx,
                            &current_db,
                            prefix,
                            format,
                            &effective_settings,
                            local.execution_identity().as_ref(),
                        ) {
                            Ok(stream) => {
                                self.dtx_manager.mark_remote_dirty(gtx, &pinned.endpoint.id);
                                return Ok(StreamingInsertTarget::Remote {
                                    member: pinned,
                                    stream,
                                });
                            }
                            Err(err) => {
                                self.mark_dtx_aborted(local, gtx);
                                return Err(err);
                            }
                        }
                    }
                    if let Err(err) = self.ensure_schema_on_member(
                        local,
                        &member,
                        &target_db,
                        &table,
                        &mut create_sql_cache,
                    ) {
                        if is_transport_error(&err) {
                            self.mark_remote_offline(&member, &err);
                            self.log(
                                ClusterLogLevel::Warning,
                                &format!(
                                    "Streaming INSERT schema sync to node '{}' failed (failing over): {err}",
                                    member.endpoint.id
                                ),
                            );
                            last_err = Some(err);
                            continue;
                        }
                        return Err(err);
                    }

                    match self.transport.begin_insert_with_identity(
                        &member.endpoint,
                        &current_db,
                        prefix,
                        format,
                        &effective_settings,
                        local.execution_identity().as_ref(),
                    ) {
                        Ok(stream) => {
                            return Ok(StreamingInsertTarget::Remote { member, stream });
                        }
                        Err(err) if is_transport_error(&err) => {
                            self.mark_remote_offline(&member, &err);
                            self.log(
                                ClusterLogLevel::Warning,
                                &format!(
                                    "Streaming INSERT to node '{}' failed before data (failing over): {err}",
                                    member.endpoint.id
                                ),
                            );
                            last_err = Some(err);
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
        }

        if let Some(gtx) = active_gtx {
            self.mark_dtx_aborted(local, gtx);
        }
        Err(last_err.unwrap_or_else(|| {
            Error::new(
                ErrorCode::IoError,
                "all candidate shards failed for streaming INSERT",
            )
        }))
    }

    pub(super) fn run_dml_broadcast(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        stmt: &Statement,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        if let Some(gtx_id) = local.active_dtx_id() {
            return self.run_dml_broadcast_in_dtx(local, gtx_id, current_db, sql, settings);
        }
        let snap = self.topology.snapshot();
        // Atomic autocommit multi-shard DML: wrap transactional row-modifying statements
        // (`UPDATE`/`DELETE`/`TRUNCATE`/`ALTER TABLE ... UPDATE|DELETE`) in an implicit
        // distributed 2PC transaction when strict consistency (`on_node_error = fail`) is active.
        // Maintenance commands (`OPTIMIZE`, partition `ALTER TABLE`) stay non-transactional.
        if !is_forbidden_in_dtx(stmt)
            && self.config.on_node_error == OnNodeError::Fail
            && !snap.remote_shards.is_empty()
            && self.transport.supports_distributed_tx()
        {
            self.run_dtx_begin(local, Some(TransactionMode::ReadWrite), current_db)?;
            let Some(gtx_id) = local.active_dtx_id() else {
                return Err(Error::internal(
                    "implicit distributed transaction missing gtx_id",
                ));
            };
            match self.run_dml_broadcast_in_dtx(local, gtx_id, current_db, sql, settings) {
                Ok(res) => {
                    self.run_dtx_commit(local)?;
                    return Ok(res);
                }
                Err(err) => {
                    let _ = self.run_dtx_rollback(local);
                    return Err(err);
                }
            }
        }
        let mut fatal_err: Option<Error> = None;
        let mut active_members = Vec::with_capacity(snap.remote_shards.len());
        let mut tasks = Vec::with_capacity(snap.remote_shards.len());
        for shard in &snap.remote_shards {
            let member = Arc::clone(&shard.primary);
            if self.should_skip_known_offline(&member) {
                let err = offline_error(&member);
                self.log(
                    ClusterLogLevel::Warning,
                    &format!(
                        "Skipping DML on offline node '{}': {}",
                        member.endpoint.id,
                        err.message()
                    ),
                );
                if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none() {
                    fatal_err = Some(err);
                }
                continue;
            }
            tasks.push((
                member.endpoint.clone(),
                current_db.to_owned(),
                sql.to_owned(),
                settings.to_vec(),
            ));
            active_members.push(member);
        }

        let pending = Arc::clone(&self.transport)
            .start_query_many_with_identity(tasks, local.execution_identity());
        let local_res = local.query_local(sql, settings);
        let remote_results = pending.wait();

        for (member, res) in active_members.into_iter().zip(remote_results) {
            if let Err(err) = res {
                if is_transport_error(&err) {
                    self.mark_remote_offline(&member, &err);
                }
                let level = if is_missing_object_error(&err) {
                    ClusterLogLevel::Debug
                } else {
                    ClusterLogLevel::Warning
                };
                self.log(
                    level,
                    &format!("DML on node '{}' failed: {err}", member.endpoint.id),
                );
                if !is_missing_object_error(&err)
                    && self.config.on_node_error == OnNodeError::Fail
                    && fatal_err.is_none()
                {
                    fatal_err = Some(err);
                }
            }
        }

        let local_out = local_res?;
        if let Some(err) = fatal_err {
            return Err(err);
        }
        Ok(local_out)
    }

    pub(super) fn run_insert_values(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        target_db: &str,
        table: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let candidates = self.select_insert_targets()?;
        let effective_settings = merge_insert_settings(local.session_insert_settings(), settings);
        let mut create_sql_cache: Option<String> = None;
        let mut last_err: Option<Error> = None;
        let est_bytes = (sql.len() as u64).max(MIN_INSERT_BYTES_ESTIMATE);

        let active_gtx = local.active_dtx_id();
        for candidate in candidates {
            match candidate {
                InsertCandidate::Local => {
                    let res = local.query_local(sql, settings)?;
                    if let Some(gtx) = active_gtx {
                        self.dtx_manager.mark_local_dirty(gtx);
                    }
                    self.note_local_written_bytes(est_bytes);
                    return Ok(res);
                }
                InsertCandidate::Remote(member) => {
                    if let Some(gtx) = active_gtx {
                        let Some(pinned) = self
                            .dtx_manager
                            .get(gtx)
                            .and_then(|rec| rec.find_pinned_remote(&member.endpoint.id))
                        else {
                            continue;
                        };
                        if !self.has_metastore()
                            && let Err(err) = self.ensure_schema_on_member(
                                local,
                                &pinned,
                                target_db,
                                table,
                                &mut create_sql_cache,
                            )
                        {
                            if is_transport_error(&err) {
                                self.log(
                                    ClusterLogLevel::Warning,
                                    &format!(
                                        "INSERT schema sync on node '{}' failed (failing over): {err}",
                                        pinned.endpoint.id
                                    ),
                                );
                                last_err = Some(err);
                                continue;
                            }
                            return Err(err);
                        }
                        if let Err(err) = self.ensure_remote_enlisted(gtx, &pinned, current_db) {
                            if is_transport_error(&err) {
                                self.log(
                                    ClusterLogLevel::Warning,
                                    &format!(
                                        "INSERT lazy tx enlistment on node '{}' failed (failing over): {err}",
                                        pinned.endpoint.id
                                    ),
                                );
                                last_err = Some(err);
                                continue;
                            }
                            return Err(err);
                        }
                        let res = self.transport.tx_query_with_identity(
                            &pinned.endpoint,
                            gtx,
                            current_db,
                            sql,
                            &effective_settings,
                            local.execution_identity().as_ref(),
                        )?;
                        self.dtx_manager.mark_remote_dirty(gtx, &pinned.endpoint.id);
                        self.note_remote_written_bytes(&pinned, est_bytes);
                        return Ok(res);
                    }
                    if let Err(err) = self.ensure_schema_on_member(
                        local,
                        &member,
                        target_db,
                        table,
                        &mut create_sql_cache,
                    ) {
                        if is_transport_error(&err) {
                            self.mark_remote_offline(&member, &err);
                            self.log(
                                ClusterLogLevel::Warning,
                                &format!(
                                    "INSERT schema sync to node '{}' failed (failing over): {err}",
                                    member.endpoint.id
                                ),
                            );
                            last_err = Some(err);
                            continue;
                        }
                        return Err(err);
                    }

                    match self.transport.query_with_identity(
                        &member.endpoint,
                        current_db,
                        sql,
                        &effective_settings,
                        local.execution_identity().as_ref(),
                    ) {
                        Ok(res) => {
                            self.note_remote_written_bytes(&member, est_bytes);
                            return Ok(res);
                        }
                        Err(err) if is_transport_error(&err) => {
                            self.mark_remote_offline(&member, &err);
                            self.log(
                                ClusterLogLevel::Warning,
                                &format!(
                                    "INSERT to node '{}' failed (failing over): {err}",
                                    member.endpoint.id
                                ),
                            );
                            last_err = Some(err);
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
        }

        Err(last_err.unwrap_or_else(|| {
            Error::new(ErrorCode::IoError, "all candidate shards failed for INSERT")
        }))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn run_insert_select(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        target_db: &str,
        table: &str,
        columns: Option<&[String]>,
        source_select: &Select,
        original_sql: Option<&str>,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        // Zero-serialization fast path: when placement chooses Local and the source SELECT
        // runs on Level 2 (DistributedTableProvider), execute the whole INSERT ... SELECT
        // natively inside `InsertCursor` in O(1) memory.
        let active_gtx = local.active_dtx_id();
        let candidates = self.select_insert_targets()?;
        if let Some(orig_sql) = original_sql
            && matches!(candidates.first(), Some(InsertCandidate::Local))
        {
            if let Some(gtx) = active_gtx {
                // Inside an active distributed transaction, run INSERT ... SELECT directly on
                // `local` via the transaction-aware provider so both read and write participate
                // in the local MVCC transaction without opening a sibling connection.
                let provider = self.distributed_table_provider_for_tx_with_identity(
                    current_db,
                    settings,
                    Some(gtx),
                    local.execution_identity(),
                );
                let res = local.query_distributed(orig_sql, settings, provider)?;
                self.dtx_manager.mark_local_dirty(gtx);
                self.note_local_written_bytes(MIN_INSERT_BYTES_ESTIMATE);
                return Ok(res);
            }
            let source_stmt = coordinator_sql::Statement::Select(Box::new(source_select.clone()));
            let source_route = classify_statement_with_udaf(
                &source_stmt,
                current_db,
                |name| local.has_temporary_object(name),
                |db, name| local.is_view(db, name),
                |name| local.is_aggregate_udf(name),
            )?;
            let uses_dag = matches!(
                source_route,
                RoutePlan::SelectDistributed { allow_dag: true }
            ) && self.transport.supports_shuffle()
                && {
                    let eff = self.effective_settings(local, settings, &source_select.settings);
                    eff.execution_mode != DistributedExecutionMode::Coordinator
                        && eff.join_mode != DistributedJoinMode::Coordinator
                        && eff.group_by_mode != DistributedGroupByMode::Coordinator
                };
            if matches!(source_route, RoutePlan::SelectDistributed { .. }) && !uses_dag {
                let provider = self.distributed_table_provider_with_identity(
                    current_db,
                    settings,
                    local.execution_identity(),
                );
                let res = local.query_distributed(orig_sql, settings, provider)?;
                self.note_local_written_bytes(MIN_INSERT_BYTES_ESTIMATE);
                return Ok(res);
            }
        }

        let select_sql = format_select(source_select, Layout::OneLine);
        self.stream_select_into_table(local, target_db, table, columns, &select_sql, settings)?;

        Ok(QueryResult {
            columns: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
        })
    }

    /**
     * Execute `CREATE TABLE [IF NOT EXISTS] target AS SELECT ...` over distributed tables:
     * infer schema from the query plan without scanning rows, broadcast `CREATE TABLE` DDL
     * to all peers, and stream resulting blocks chunk-by-chunk into one placement-selected
     * shard in O(1) coordinator memory.
     */
    #[allow(clippy::too_many_arguments)]
    pub(super) fn run_ctas_distributed(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        target_db: &str,
        table: &str,
        create_table: &CreateTable,
        source_select: &Select,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let q_db = coordinator_sql::quote_identifier(target_db);
        let q_tbl = coordinator_sql::quote_identifier(table);
        if create_table.if_not_exists {
            let exists_sql = format!("EXISTS TABLE {q_db}.{q_tbl}");
            let res = local.query_local(&exists_sql, settings)?;
            if res
                .rows
                .first()
                .and_then(|r| r.first())
                .and_then(|v| v.as_u64())
                .unwrap_or(0)
                != 0
            {
                return Ok(QueryResult {
                    columns: Vec::new(),
                    types: Vec::new(),
                    rows: Vec::new(),
                });
            }
        }

        let select_sql = format_select(source_select, Layout::OneLine);
        let provider = self.distributed_table_provider_with_identity(
            current_db,
            settings,
            local.execution_identity(),
        );

        // Prefer zero-row schema inference via the query planner; fall back to evaluating
        // the source only on mock executors that do not implement `infer_select_schema`.
        let (inferred_cols, inferred_types, fallback_rows) =
            match local.infer_select_schema(&select_sql, settings, Some(provider)) {
                Ok((cols, types)) => (cols, types, None),
                Err(err) if err.error_code() == ErrorCode::UnsupportedFeature => {
                    let res = self.execute_query(local, &select_sql, settings)?;
                    (res.columns.clone(), res.types.clone(), Some(res))
                }
                Err(err) => return Err(err),
            };

        if inferred_cols.is_empty() || inferred_cols.len() != inferred_types.len() {
            return Err(Error::new(
                ErrorCode::SyntaxError,
                "CREATE TABLE ... AS SELECT requires a query with at least one column",
            ));
        }

        let mut col_defs = Vec::with_capacity(inferred_cols.len());
        for (name, ty) in inferred_cols.iter().zip(inferred_types.iter()) {
            col_defs.push(format!(
                "{} {}",
                coordinator_sql::quote_identifier(name),
                ty
            ));
        }
        let if_not_exists = if create_table.if_not_exists {
            "IF NOT EXISTS "
        } else {
            ""
        };
        let storage_clause = create_table
            .storage
            .as_ref()
            .map(|s| s.source.trim())
            .filter(|s| !s.is_empty());
        let create_sql = match storage_clause {
            Some(clause) => format!(
                "CREATE TABLE {if_not_exists}{q_db}.{q_tbl} ({}) {clause}",
                col_defs.join(", ")
            ),
            None => format!(
                "CREATE TABLE {if_not_exists}{q_db}.{q_tbl} ({})",
                col_defs.join(", ")
            ),
        };

        self.run_ddl_broadcast(
            local,
            current_db,
            &create_sql,
            settings,
            CacheInvalidation::None,
            Some((target_db.to_owned(), table.to_owned())),
        )?;

        if let Some(source_rows) = fallback_rows {
            self.write_rows_via_placement(local, target_db, table, None, source_rows, settings)?;
        } else {
            self.stream_select_into_table(local, target_db, table, None, &select_sql, settings)?;
        }

        Ok(QueryResult {
            columns: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
        })
    }

    /**
     * Stream columnar blocks from `select_sql` chunk-by-chunk (~1 MiB TSV chunks) into a
     * single placement-selected shard without buffering the full result in coordinator RAM.
     */
    fn stream_select_into_table(
        &self,
        local: &mut dyn LocalExecutor,
        target_db: &str,
        table: &str,
        columns: Option<&[String]>,
        select_sql: &str,
        settings: &[Setting],
    ) -> Result<(), Error> {
        let mut prefix = format!(
            "INSERT INTO {}.{}",
            coordinator_sql::quote_identifier(target_db),
            coordinator_sql::quote_identifier(table)
        );
        if let Some(cols) = columns {
            prefix.push_str(" (");
            for (i, col) in cols.iter().enumerate() {
                if i > 0 {
                    prefix.push_str(", ");
                }
                prefix.push_str(&coordinator_sql::quote_identifier(col));
            }
            prefix.push(')');
        }

        let in_tx = local.active_dtx_id().is_some();
        if in_tx {
            // Inside a DTX, drain `source_stream` BEFORE opening a remote `REQUEST_TX_INSERT`
            // stream: otherwise a remote participant holding its per-tx mutex for `run_tx_insert`
            // would circularly deadlock when `source_stream` sends `REQUEST_TX_QUERY_STREAM` to
            // that same shard.
            let mut buffered = Vec::new();
            let mut any_rows = false;
            {
                let mut source_stream = self.execute_query_stream(local, select_sql, settings)?;
                let batch_schema = schema(source_stream.columns(), source_stream.types());
                while let Some(block) = source_stream.next_block()? {
                    if block.rows() == 0 {
                        continue;
                    }
                    any_rows = true;
                    let rows = block.to_rows()?;
                    let mut batch = Some(OwnedBatch { first_row: 0, rows });
                    let mut src = FnBatchSource::new(batch_schema.clone(), || Ok(batch.take()));
                    render(
                        &mut src,
                        Format::TSV,
                        Style::Plain,
                        &FormatOptions::default(),
                        &mut buffered,
                    )?;
                }
            }
            if !any_rows || buffered.is_empty() {
                return Ok(());
            }
            let est_bytes = (buffered.len() as u64).max(MIN_INSERT_BYTES_ESTIMATE);
            match self.begin_streaming_insert(local, &prefix, "TSV", settings)? {
                StreamingInsertTarget::Remote { member, mut stream } => {
                    for chunk in buffered.chunks(INSERT_STREAM_CHUNK_BYTES) {
                        if let Err(err) = stream.send_chunk(chunk) {
                            if is_transport_error(&err) {
                                self.mark_remote_offline(&member, &err);
                            }
                            return Err(err);
                        }
                    }
                    if let Err(err) = stream.finish() {
                        if is_transport_error(&err) {
                            self.mark_remote_offline(&member, &err);
                        }
                        return Err(err);
                    }
                    self.note_remote_written_bytes(&member, est_bytes);
                }
                StreamingInsertTarget::Local => {
                    local.insert_local_tsv(&prefix, &buffered, settings)?;
                    self.note_local_written_bytes(est_bytes);
                }
            }
            return Ok(());
        }

        // Open the target sink before borrowing `local` for `source_stream`.
        let target = self.begin_streaming_insert(local, &prefix, "TSV", settings)?;
        enum ActiveSink {
            Remote {
                member: Arc<RemoteMember>,
                stream: Box<dyn RemoteInsertStream>,
            },
            LocalStream(Box<dyn RemoteInsertStream>),
            LocalBufferedFallback(Vec<u8>),
        }

        let mut sink = match target {
            StreamingInsertTarget::Remote { member, stream } => {
                ActiveSink::Remote { member, stream }
            }
            StreamingInsertTarget::Local => {
                match local.open_local_insert_stream(&prefix, "TSV", settings) {
                    Ok(stream) => ActiveSink::LocalStream(stream),
                    Err(err) if err.error_code() == ErrorCode::UnsupportedFeature => {
                        ActiveSink::LocalBufferedFallback(Vec::new())
                    }
                    Err(err) => return Err(err),
                }
            }
        };

        let mut total_bytes: u64 = 0;
        let mut any_rows = false;
        {
            let mut source_stream = self.execute_query_stream(local, select_sql, settings)?;
            let batch_schema = schema(source_stream.columns(), source_stream.types());
            let mut chunk_buf: Vec<u8> = Vec::with_capacity(INSERT_STREAM_CHUNK_BYTES);

            while let Some(block) = source_stream.next_block()? {
                if block.rows() == 0 {
                    continue;
                }
                any_rows = true;
                let rows = block.to_rows()?;
                let mut batch = Some(OwnedBatch { first_row: 0, rows });
                let mut src = FnBatchSource::new(batch_schema.clone(), || Ok(batch.take()));
                render(
                    &mut src,
                    Format::TSV,
                    Style::Plain,
                    &FormatOptions::default(),
                    &mut chunk_buf,
                )?;
                if chunk_buf.len() >= INSERT_STREAM_CHUNK_BYTES {
                    total_bytes = total_bytes.saturating_add(chunk_buf.len() as u64);
                    match &mut sink {
                        ActiveSink::Remote { member, stream } => {
                            if let Err(err) = stream.send_chunk(&chunk_buf) {
                                if is_transport_error(&err) {
                                    self.mark_remote_offline(member, &err);
                                }
                                return Err(err);
                            }
                        }
                        ActiveSink::LocalStream(stream) => {
                            stream.send_chunk(&chunk_buf)?;
                        }
                        ActiveSink::LocalBufferedFallback(buf) => {
                            buf.extend_from_slice(&chunk_buf);
                        }
                    }
                    chunk_buf.clear();
                }
            }

            if !chunk_buf.is_empty() {
                total_bytes = total_bytes.saturating_add(chunk_buf.len() as u64);
                match &mut sink {
                    ActiveSink::Remote { member, stream } => {
                        if let Err(err) = stream.send_chunk(&chunk_buf) {
                            if is_transport_error(&err) {
                                self.mark_remote_offline(member, &err);
                            }
                            return Err(err);
                        }
                    }
                    ActiveSink::LocalStream(stream) => {
                        stream.send_chunk(&chunk_buf)?;
                    }
                    ActiveSink::LocalBufferedFallback(buf) => {
                        buf.extend_from_slice(&chunk_buf);
                    }
                }
                chunk_buf.clear();
            }
        }

        let est_bytes = total_bytes.max(MIN_INSERT_BYTES_ESTIMATE);
        match sink {
            ActiveSink::Remote { member, stream } => {
                if let Err(err) = stream.finish() {
                    if is_transport_error(&err) {
                        self.mark_remote_offline(&member, &err);
                    }
                    return Err(err);
                }
                if any_rows {
                    self.note_remote_written_bytes(&member, est_bytes);
                }
            }
            ActiveSink::LocalStream(stream) => {
                if any_rows {
                    stream.finish()?;
                    self.note_local_written_bytes(est_bytes);
                } else {
                    drop(stream);
                }
            }
            ActiveSink::LocalBufferedFallback(buf) => {
                if any_rows && !buf.is_empty() {
                    local.insert_local_tsv(&prefix, &buf, settings)?;
                    self.note_local_written_bytes(est_bytes);
                }
            }
        }
        Ok(())
    }

    /** Encode `source_rows` as TSV and write them to one placement-selected shard (fallback for mock executors). */
    fn write_rows_via_placement(
        &self,
        local: &mut dyn LocalExecutor,
        target_db: &str,
        table: &str,
        columns: Option<&[String]>,
        source_rows: QueryResult,
        settings: &[Setting],
    ) -> Result<(), Error> {
        if source_rows.rows.is_empty() {
            return Ok(());
        }

        let mut tsv_bytes = Vec::new();
        let batch_schema = schema(&source_rows.columns, &source_rows.types);
        let mut batch = Some(OwnedBatch {
            first_row: 0,
            rows: source_rows.rows,
        });
        let mut source = FnBatchSource::new(batch_schema, || Ok(batch.take()));
        render(
            &mut source,
            Format::TSV,
            Style::Plain,
            &FormatOptions::default(),
            &mut tsv_bytes,
        )?;

        let mut prefix = format!(
            "INSERT INTO {}.{}",
            coordinator_sql::quote_identifier(target_db),
            coordinator_sql::quote_identifier(table)
        );
        if let Some(cols) = columns {
            prefix.push_str(" (");
            for (i, col) in cols.iter().enumerate() {
                if i > 0 {
                    prefix.push_str(", ");
                }
                prefix.push_str(&coordinator_sql::quote_identifier(col));
            }
            prefix.push(')');
        }

        let est_bytes = (tsv_bytes.len() as u64).max(MIN_INSERT_BYTES_ESTIMATE);
        match self.begin_streaming_insert(local, &prefix, "TSV", settings)? {
            StreamingInsertTarget::Local => {
                local.insert_local_tsv(&prefix, &tsv_bytes, settings)?;
                self.note_local_written_bytes(est_bytes);
            }
            StreamingInsertTarget::Remote { member, mut stream } => {
                let res = stream.send_chunk(&tsv_bytes).and_then(|()| stream.finish());
                match res {
                    Ok(()) => self.note_remote_written_bytes(&member, est_bytes),
                    Err(err) => {
                        if is_transport_error(&err) {
                            self.mark_remote_offline(&member, &err);
                        }
                        return Err(err);
                    }
                }
            }
        }
        Ok(())
    }

    /**
     * Execute `INSERT INTO FUNCTION s3Cluster/r2Cluster(...) SELECT ...` in parallel across the
     * local shard and every live remote shard, giving each shard a distinct `{shard}` output key.
     */
    pub(super) fn run_insert_object_cluster(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        call: &crate::object_cluster::ObjectClusterCall,
        insert: &coordinator_sql::Insert,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        use crate::object_cluster::rewrite_insert_for_shard;

        if call.cluster_name != "default" {
            return Err(Error::new(
                ErrorCode::ClusterDoesntExist,
                format!("Requested cluster '{}' not found", call.cluster_name),
            ));
        }
        let snap = self.topology.snapshot();
        let local_sql = rewrite_insert_for_shard(insert, call.kind, &snap.local_shard_id)?;

        let mut remote_jobs: Vec<(String, NodeEndpoint, String)> = Vec::new();
        for shard in &snap.remote_shards {
            if self.should_skip_known_offline(&shard.primary) {
                if self.config.on_node_error == OnNodeError::Fail {
                    return Err(Error::new(
                        ErrorCode::IoError,
                        format!(
                            "primary '{}' of shard '{}' is offline during cluster object export",
                            shard.primary.endpoint.id, shard.id
                        ),
                    ));
                }
                continue;
            }
            let shard_sql = rewrite_insert_for_shard(insert, call.kind, &shard.id)?;
            remote_jobs.push((shard.id.clone(), shard.primary.endpoint.clone(), shard_sql));
        }

        // Dispatch remote shard exports before running local export so all shards upload in parallel.
        let pending = if !remote_jobs.is_empty() {
            let identity = local.execution_identity();
            let requests: Vec<ShardFallbackRequest> = remote_jobs
                .into_iter()
                .map(|(shard_id, endpoint, sql)| ShardFallbackRequest {
                    shard_id,
                    primary_id: endpoint.id.clone(),
                    candidates: vec![endpoint],
                    current_db: current_db.to_owned(),
                    sql,
                    settings: settings.to_vec(),
                    gtx_id: None,
                    identity: identity.clone(),
                })
                .collect();
            Some(Arc::clone(&self.transport).start_query_fallback_many(requests))
        } else {
            None
        };

        let local_res = local.query_local(&local_sql, settings);
        let mut remote_err: Option<Error> = None;
        if let Some(pending) = pending {
            for outcome in pending.wait() {
                if let Err(err) = outcome.result {
                    if !is_transport_error(&err) || self.config.on_node_error == OnNodeError::Fail {
                        if remote_err.is_none() {
                            remote_err = Some(err);
                        }
                    } else {
                        self.log(
                            ClusterLogLevel::Warning,
                            &format!("Remote shard cluster object export failed (skipped): {err}"),
                        );
                    }
                }
            }
        }
        let local_ok = local_res?;
        if let Some(err) = remote_err {
            return Err(err);
        }
        Ok(local_ok)
    }
}

/**
 * Merge session-level `async_insert` `SET` overrides with per-request `settings`.
 *
 * Per-request settings win over session overrides (matching case-insensitively on name).
 */
pub(super) fn merge_insert_settings(session: Vec<Setting>, request: &[Setting]) -> Vec<Setting> {
    if session.is_empty() {
        return request.to_vec();
    }
    if request.is_empty() {
        return session;
    }
    let mut merged = session;
    for req in request {
        if let Some(existing) = merged
            .iter_mut()
            .find(|s| s.name.eq_ignore_ascii_case(&req.name))
        {
            existing.value = req.value.clone();
        } else {
            merged.push(req.clone());
        }
    }
    merged
}
