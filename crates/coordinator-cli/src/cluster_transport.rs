/*!
 * Async native TCP/TLS transport, per-node secret authentication, and local session adapter
 * bridging `coordinator-cli` to [`coordinator_cluster`].
 *
 * All inter-shard RPCs, multi-shard fan-outs, merged streaming scans, and MPP Shuffle
 * peer-to-peer block pushes run asynchronously on the server's shared Tokio I/O runtime
 * without spawning per-shard or per-query OS threads.
 */

use crate::VERSION;
use crate::log::{Level, Logger};
use crate::protocol::{
    ClientMetadata, HELLO_FLAG_LOCAL_ONLY, PROTOCOL_VERSION, STATUS_ERROR, STATUS_OK,
    STATUS_STREAM_BATCH, STATUS_STREAM_BLOCK, STATUS_STREAM_END, STATUS_STREAM_HEADER,
    decode_backup_shard_response, decode_error, decode_hello, decode_kill_backup_response,
    decode_node_status, decode_restore_shard_response, decode_result,
    decode_search_scatter_branch_header, decode_search_scatter_open,
    decode_search_term_stats_response, decode_stream_batch, decode_stream_block,
    decode_stream_header, decode_table_stats, decode_tx_prepare_response,
    read_frame_with_limit_async, write_backup_shard_with_limit, write_dag_stage_scatter_with_limit,
    write_dag_stage_stream_with_limit, write_fetch_by_locator_with_limit, write_hello_with_flags,
    write_insert_data, write_insert_end, write_insert_with_limit, write_kill_backup_with_limit,
    write_node_status, write_query_settings_with_limit, write_query_stream_settings_with_limit,
    write_query_stream_with_limit, write_query_with_limit, write_restore_shard_with_limit,
    write_search_release_snapshot_with_limit, write_search_scatter_with_limit,
    write_search_term_stats_with_limit, write_shard_insert_with_limit,
    write_shard_query_stream_with_limit, write_shard_query_with_limit,
    write_shuffle_abort_with_limit, write_shuffle_eof_with_limit, write_shuffle_prepare_with_limit,
    write_shuffle_push_with_limit, write_table_stats_with_limit, write_tx_abort_with_limit,
    write_tx_begin_with_limit, write_tx_commit_with_limit, write_tx_insert_with_limit,
    write_tx_prepare_with_limit, write_tx_query_stream_with_limit, write_tx_query_with_limit,
    write_tx_savepoint_with_limit,
};
use crate::server::{InsertDecoder, append_insert_rows, flush_insert_rows};
use crate::tls::{self, AsyncClientStream, ClientStream, TlsClientCache};
use coordinator::{
    BackupJobRegistration, BackupOperation, Bm25GlobalStats, Bm25TermStats, ClusterBackupHandle,
    ClusterStats, Connection, DagPlanConfig, DataType, DistributedDag, DistributedTableProvider,
    Error, ErrorCode, ExchangeSource, QueryParams, QueryResult, QueryStream, RowLocator,
    SearchScatterBranchInput, ServerContext, ShardBackupOptions, ShardBackupReport,
    ShardRestoreOptions, ShardRestoreReport, TableDef, TableStatsSnapshot,
};
use coordinator_cluster::transport::ChannelShardStream;
use coordinator_cluster::{
    ClusterBackupJobSpec, ClusterBackupMonitor, ClusterLogHook, ClusterLogLevel,
    DagStageScatterRequest, DagStageStreamRequest, FetchByLocatorRequest, FetchByLocatorResponse,
    LocalBlockStream, LocalDiskProbe, LocalExecutor, MERGED_STREAM_CHANNEL_CAPACITY,
    MergedStreamItem, MultiShardStream, NodeAuth, NodeEndpoint, NodeStatusInfo, NodeTransport,
    OnNodeError, PendingBatch, PendingShardStream, RemoteInsertStream, RemoteResultStream,
    SearchScatterBranch, SearchScatterBranchResult, SearchScatterRequest, SearchScatterResponse,
    SearchTermStatsRequest, SearchTermStatsResponse, ShardBackupRequest, ShardBackupResult,
    ShardFallbackOutcome, ShardFallbackRequest, ShardRestoreRequest, ShardRestoreResult,
    ShardSearchScatterFallbackRequest, ShardSequenceState, ShardTermStatsFallbackRequest,
    ShufflePrepareRequest, ShufflePushSink, StreamShardEvent, TimedRemoteStream, TxSavepointOp,
    is_missing_object_error, is_transport_error,
};
use coordinator_columns::{Block, BlockSchema};
use coordinator_files::DiskSpace;
use coordinator_memory::MemoryTracker;
use coordinator_sql::{Setting, quote_identifier};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};

/** Synthetic username sent in `HELLO` when authenticating with a node's personal `<secret>`. */
pub(crate) const NODE_AUTH_USER: &str = "__node__";

/** Maximum idle TCP connections retained per remote node in [`NativeNodeTransport`]. */
const MAX_POOL_PER_NODE: usize = 32;

/** Bounded in-flight block buffer per single-shard remote result stream. */
const RESULT_STREAM_CHANNEL_CAPACITY: usize = 4;

/** Bounded in-flight block buffer per peer-to-peer shuffle push sink. */
const SHUFFLE_PUSH_CHANNEL_CAPACITY: usize = 4;

/** Compute the SHA-256 digest of a server's personal `<self><secret>` key. */
pub(crate) fn hash_node_secret(secret: &str) -> [u8; 32] {
    Sha256::digest(secret.as_bytes()).into()
}

/** Verify a candidate node secret against its precomputed digest in constant time. */
pub(crate) fn verify_node_secret(expected: &[u8; 32], provided: &str) -> bool {
    let actual = Sha256::digest(provided.as_bytes());
    expected.as_slice().ct_eq(actual.as_slice()).into()
}

/** Logger bridge forwarding [`coordinator_cluster`] events into the server logger. */
pub(crate) fn cluster_log_hook() -> ClusterLogHook {
    const LOGGER: Logger = Logger::new("NodeCoordinator");
    Arc::new(|level, message| {
        let log_level = match level {
            ClusterLogLevel::Debug => Level::Debug,
            ClusterLogLevel::Warning => Level::Warning,
        };
        LOGGER.write(log_level, None, format_args!("{message}"));
    })
}

/** Local filesystem disk-space probe backed by [`ServerContext::disk_space`]. */
pub(crate) struct ServerDiskProbe {
    context: Arc<ServerContext>,
}

impl ServerDiskProbe {
    pub(crate) fn new(context: Arc<ServerContext>) -> Self {
        Self { context }
    }
}

impl LocalDiskProbe for ServerDiskProbe {
    fn disk_space(&self) -> Result<Option<DiskSpace>, Error> {
        self.context.disk_space()
    }
}

/** Adapter exposing a mutable [`Connection`] as a [`LocalExecutor`] for one request. */
pub(crate) struct ConnectionLocalExecutor<'a> {
    db: &'a mut Connection,
}

impl<'a> ConnectionLocalExecutor<'a> {
    pub(crate) fn new(db: &'a mut Connection) -> Self {
        Self { db }
    }
}

impl LocalExecutor for ConnectionLocalExecutor<'_> {
    fn current_database(&self) -> &str {
        self.db.current_database()
    }

    fn current_user(&self) -> &str {
        self.db.current_user()
    }

    fn active_roles(&self) -> coordinator::ActiveRoleSet {
        self.db.active_roles()
    }

    fn access_version(&self) -> u64 {
        self.db
            .access_store()
            .map(|store| store.sql_version())
            .unwrap_or(0)
    }

    fn has_system_privilege(&self) -> bool {
        self.db.has_system_privilege()
    }

    fn has_temporary_object(&self, name: &str) -> bool {
        self.db.has_temporary_object(name)
    }

    fn is_view(&self, db: &str, name: &str) -> bool {
        self.db.is_view(db, name)
    }

    fn is_aggregate_udf(&self, name: &str) -> bool {
        self.db.is_aggregate_udf(name)
    }

    fn in_transaction(&self) -> bool {
        self.db.in_transaction()
    }

    fn active_dtx_id(&self) -> Option<u128> {
        self.db.active_dtx_id()
    }

    fn set_active_dtx_id(&mut self, id: Option<u128>) {
        self.db.set_active_dtx_id(id);
    }

    fn prepare_external_tx(&mut self, gtx_id: u128, lock_timeout: Duration) -> Result<bool, Error> {
        self.db.prepare_external_tx(gtx_id, lock_timeout)
    }

    fn commit_prepared_tx(&mut self) -> Result<(), Error> {
        self.db.commit_prepared_tx()
    }

    fn abort_prepared_tx(&mut self) {
        self.db.abort_prepared_tx();
    }

    fn detach_prepared_tx(&mut self) {
        self.db.detach_prepared_tx();
    }

    fn table_def(&self, db: &str, name: &str) -> Option<TableDef> {
        self.db.table_def(db, name)
    }

    fn table_stats(&mut self, db: &str, name: &str) -> Result<Option<TableStatsSnapshot>, Error> {
        self.db.table_storage_stats(db, name)
    }

    fn collect_bm25_term_stats(
        &mut self,
        db: &str,
        table: &str,
        probes: &[(String, String)],
    ) -> Result<Vec<Option<Bm25TermStats>>, Error> {
        self.db.collect_bm25_term_stats(db, table, probes)
    }

    fn execute_search_scatter(
        &mut self,
        db: &str,
        table: &str,
        branches: &[SearchScatterBranch],
        settings: &[Setting],
        bm25_global_stats: Option<Arc<Bm25GlobalStats>>,
        pin_snapshot: bool,
        snapshot_ttl_ms: u64,
    ) -> Result<SearchScatterResponse, Error> {
        let inputs: Vec<SearchScatterBranchInput> = branches
            .iter()
            .map(|b| SearchScatterBranchInput {
                branch_id: b.branch_id,
                sql: b.sql.clone(),
                include_row_locator: b.include_row_locator,
            })
            .collect();
        let output = self.db.execute_search_scatter(
            db,
            table,
            &inputs,
            settings,
            bm25_global_stats,
            pin_snapshot,
            snapshot_ttl_ms,
        )?;
        Ok(SearchScatterResponse {
            snapshot_token: output.snapshot_token,
            branches: output
                .branches
                .into_iter()
                .map(|b| SearchScatterBranchResult {
                    branch_id: b.branch_id,
                    columns: b.columns,
                    types: b.types,
                    has_row_locator: b.has_row_locator,
                    blocks: b.blocks,
                })
                .collect(),
            wire_bytes: 0,
        })
    }

    fn fetch_rows_by_locator(
        &mut self,
        snapshot_token: u64,
        locators: &[RowLocator],
        columns: &[usize],
        release_snapshot: bool,
    ) -> Result<Block, Error> {
        self.db
            .fetch_rows_by_locator(snapshot_token, locators, columns, release_snapshot)
    }

    fn release_search_snapshot(&self, snapshot_token: u64) -> bool {
        self.db.release_search_snapshot(snapshot_token)
    }

    fn session_cluster_settings(&self) -> Vec<Setting> {
        self.db.session_cluster_settings()
    }

    fn session_insert_settings(&self) -> Vec<Setting> {
        self.db.session_insert_settings()
    }

    fn authorize_statement(&self, statement: &coordinator_sql::Statement) -> Result<(), Error> {
        self.db.authorize_statement(statement)
    }

    fn prepare_access_mutation(
        &self,
        statement: &coordinator_sql::Statement,
    ) -> Result<coordinator::AccessMutation, Error> {
        self.db.prepare_access_mutation(statement)
    }

    fn query_local(&mut self, sql: &str, settings: &[Setting]) -> Result<QueryResult, Error> {
        self.db.query_with_settings(sql, settings)
    }

    fn query_local_stream<'a>(
        &'a mut self,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        let stream = self.db.query_stream_with_settings(sql, settings)?;
        Ok(Box::new(LocalQueryStreamAdapter { stream }))
    }

    fn query_local_with_params(
        &mut self,
        sql: &str,
        params: &coordinator::QueryParams,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        self.db.query_with_query_params(sql, params, settings)
    }

    fn execute_prepared_local(
        &mut self,
        name: &str,
        params: &coordinator::QueryParams,
    ) -> Result<QueryResult, Error> {
        self.db.execute_prepared_params(name, params)
    }

    fn expand_prepared_statement(
        &mut self,
        name: &str,
        args: &[coordinator_sql::Expr],
    ) -> Result<String, Error> {
        self.db.expand_prepared_sql(name, args)
    }

    fn expand_prepared_with_params(
        &self,
        name: &str,
        params: &coordinator::QueryParams,
    ) -> Result<String, Error> {
        self.db.expand_prepared_sql_with_params(name, params)
    }

    fn expand_parameterized_sql(
        &self,
        sql: &str,
        params: &coordinator::QueryParams,
    ) -> Result<String, Error> {
        self.db.expand_parameterized_sql(sql, params)
    }

    fn query_distributed(
        &mut self,
        sql: &str,
        settings: &[Setting],
        provider: Arc<dyn DistributedTableProvider>,
    ) -> Result<QueryResult, Error> {
        self.db
            .query_with_distributed_provider(sql, settings, provider)
    }

    fn query_distributed_stream<'a>(
        &'a mut self,
        sql: &str,
        settings: &[Setting],
        provider: Arc<dyn DistributedTableProvider>,
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        let stream = self
            .db
            .query_stream_with_distributed_provider(sql, settings, provider)?;
        Ok(Box::new(LocalQueryStreamAdapter { stream }))
    }

    fn infer_select_schema(
        &mut self,
        sql: &str,
        settings: &[Setting],
        provider: Option<Arc<dyn DistributedTableProvider>>,
    ) -> Result<(Vec<String>, Vec<DataType>), Error> {
        self.db.infer_select_schema(sql, settings, provider)
    }

    fn open_local_insert_stream(
        &self,
        prefix: &str,
        format: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteInsertStream>, Error> {
        let sibling = self.db.open_sibling()?;
        let decoder = InsertDecoder::new(format)?;
        Ok(Box::new(LocalStreamingInsertSink {
            db: sibling,
            prefix: prefix.to_owned(),
            format: format.to_owned(),
            settings: settings.to_vec(),
            decoder,
            rows: Vec::new(),
            batch_bytes: 0,
            finished: false,
        }))
    }

    fn insert_local_tsv(
        &mut self,
        prefix: &str,
        tsv_bytes: &[u8],
        settings: &[Setting],
    ) -> Result<(), Error> {
        let mut decoder = InsertDecoder::new("TSV")?;
        let mut rows = Vec::new();
        let mut batch_bytes = 0usize;
        let decoded = decoder.push(tsv_bytes)?;
        let res = append_insert_rows(
            self.db,
            prefix,
            "TSV",
            settings,
            &mut rows,
            &mut batch_bytes,
            decoded,
        )
        .and_then(|()| {
            let tail = decoder.finish()?;
            append_insert_rows(
                self.db,
                prefix,
                "TSV",
                settings,
                &mut rows,
                &mut batch_bytes,
                tail,
            )
        })
        .and_then(|()| flush_insert_rows(self.db, prefix, "TSV", settings, &mut rows, true));
        if let Err(ref error) = res {
            self.db.abort_batch_with_error(prefix, "TSV", error);
        }
        res
    }

    fn list_cluster_object_keys(
        &self,
        kind: coordinator::ObjectStorageKind,
        args: &[coordinator_sql::TableFunctionArg],
    ) -> Result<Vec<(String, u64)>, Error> {
        self.db.list_cluster_object_keys(kind, args)
    }

    fn collect_select_user_tables(
        &mut self,
        sql: &str,
        settings: &[Setting],
        params: &QueryParams,
    ) -> Result<Vec<(String, String)>, Error> {
        self.db.collect_select_user_tables(sql, settings, params)
    }

    fn plan_distributed_dag(
        &mut self,
        sql: &str,
        settings: &[Setting],
        params: &QueryParams,
        cluster_stats: &ClusterStats,
        dag_config: DagPlanConfig,
    ) -> Result<DistributedDag, Error> {
        self.db
            .plan_distributed_dag(sql, settings, params, cluster_stats, dag_config)
    }

    fn execute_dag_stage_stream<'a>(
        &'a mut self,
        sql: &str,
        settings: &[Setting],
        params: &QueryParams,
        cluster_stats: &ClusterStats,
        dag_config: DagPlanConfig,
        stage_id: u16,
        expected_fingerprint: u64,
        exchange_source: Option<Arc<dyn ExchangeSource>>,
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        let stream = self.db.execute_dag_stage_stream(
            sql,
            settings,
            params,
            cluster_stats,
            dag_config,
            stage_id,
            expected_fingerprint,
            exchange_source,
        )?;
        Ok(Box::new(LocalQueryStreamAdapter { stream }))
    }

    fn execute_shard_backup(
        &mut self,
        req: &ShardBackupRequest,
    ) -> Result<ShardBackupResult, Error> {
        run_connection_shard_backup(self.db, req)
    }

    fn execute_shard_restore(
        &mut self,
        req: &ShardRestoreRequest,
    ) -> Result<ShardRestoreResult, Error> {
        run_connection_shard_restore(self.db, req)
    }

    fn kill_local_backup(&self, backup_id: &str) -> Result<bool, Error> {
        self.db.kill_local_backup(backup_id)
    }

    fn backup_acquire_lock(
        &self,
        dest: &coordinator_sql::BackupDestination,
    ) -> Result<Box<dyn Send + Sync>, Error> {
        let guard = self.db.backup_acquire_lock(dest)?;
        Ok(Box::new(guard))
    }

    fn backup_write_manifest(
        &self,
        dest: &coordinator_sql::BackupDestination,
        rel_path: &str,
        bytes: &[u8],
    ) -> Result<(), Error> {
        self.db.backup_write_manifest(dest, rel_path, bytes)
    }

    fn backup_read_manifest(
        &self,
        dest: &coordinator_sql::BackupDestination,
        rel_path: &str,
    ) -> Result<Option<Vec<u8>>, Error> {
        self.db.backup_read_manifest(dest, rel_path)
    }

    fn backup_remove_prefix(
        &self,
        dest: &coordinator_sql::BackupDestination,
        rel_prefix: &str,
    ) -> Result<(), Error> {
        self.db.backup_remove_prefix(dest, rel_prefix)
    }

    fn register_cluster_backup_job(
        &self,
        spec: ClusterBackupJobSpec,
    ) -> Result<Arc<dyn ClusterBackupMonitor>, Error> {
        let handle = self.db.register_cluster_backup_job(BackupJobRegistration {
            id: spec.id,
            operation: if spec.is_restore {
                BackupOperation::Restore
            } else {
                BackupOperation::Backup
            },
            target_scope: spec.target_scope,
            destination: spec.destination,
            base_backup: spec.base_backup,
            user_name: spec.user_name,
            is_cluster: true,
        })?;
        Ok(Arc::new(EngineClusterBackupMonitor { handle }))
    }

    fn spawn_local_backup_executor(&self) -> Result<Box<dyn LocalExecutor + Send>, Error> {
        let sibling = self.db.open_sibling()?;
        Ok(Box::new(OwnedConnectionLocalExecutor { db: sibling }))
    }
}

/** Adapter bridging [`coordinator::ClusterBackupHandle`] into [`ClusterBackupMonitor`]. */
struct EngineClusterBackupMonitor {
    handle: ClusterBackupHandle,
}

impl ClusterBackupMonitor for EngineClusterBackupMonitor {
    fn is_cancelled(&self) -> bool {
        self.handle.job().is_cancelled()
    }

    fn request_cancel(&self) {
        let _ = self.handle.job().request_cancel();
    }

    fn set_totals(&self, files_total: u64, bytes_total: u64) {
        self.handle.job().set_totals(files_total, bytes_total);
    }

    fn add_progress(&self, files_copied: u64, files_reused: u64, bytes_written: u64) {
        self.handle.job().add_files_copied(files_copied);
        self.handle.job().add_files_reused(files_reused, 0);
        self.handle.job().add_bytes_written(bytes_written);
    }

    fn complete(&self) {
        self.handle.complete();
    }

    fn fail(&self, error: &Error) {
        self.handle.fail(error);
    }
}

/** Owned sibling [`Connection`] implementing [`LocalExecutor`] for async cluster backups. */
struct OwnedConnectionLocalExecutor {
    db: Connection,
}

impl LocalExecutor for OwnedConnectionLocalExecutor {
    fn current_database(&self) -> &str {
        self.db.current_database()
    }

    fn current_user(&self) -> &str {
        self.db.current_user()
    }

    fn active_roles(&self) -> coordinator::ActiveRoleSet {
        self.db.active_roles()
    }

    fn access_version(&self) -> u64 {
        self.db
            .access_store()
            .map(|store| store.sql_version())
            .unwrap_or(0)
    }

    fn has_system_privilege(&self) -> bool {
        self.db.has_system_privilege()
    }

    fn has_temporary_object(&self, name: &str) -> bool {
        self.db.has_temporary_object(name)
    }

    fn is_view(&self, db: &str, name: &str) -> bool {
        self.db.is_view(db, name)
    }

    fn is_aggregate_udf(&self, name: &str) -> bool {
        self.db.is_aggregate_udf(name)
    }

    fn table_def(&self, db: &str, name: &str) -> Option<TableDef> {
        self.db.table_def(db, name)
    }

    fn authorize_statement(&self, statement: &coordinator_sql::Statement) -> Result<(), Error> {
        self.db.authorize_statement(statement)
    }

    fn prepare_access_mutation(
        &self,
        statement: &coordinator_sql::Statement,
    ) -> Result<coordinator::AccessMutation, Error> {
        self.db.prepare_access_mutation(statement)
    }

    fn query_local(&mut self, sql: &str, settings: &[Setting]) -> Result<QueryResult, Error> {
        ConnectionLocalExecutor::new(&mut self.db).query_local(sql, settings)
    }

    fn insert_local_tsv(
        &mut self,
        prefix: &str,
        tsv_bytes: &[u8],
        settings: &[Setting],
    ) -> Result<(), Error> {
        ConnectionLocalExecutor::new(&mut self.db).insert_local_tsv(prefix, tsv_bytes, settings)
    }

    fn execute_shard_backup(
        &mut self,
        req: &ShardBackupRequest,
    ) -> Result<ShardBackupResult, Error> {
        run_connection_shard_backup(&mut self.db, req)
    }

    fn execute_shard_restore(
        &mut self,
        req: &ShardRestoreRequest,
    ) -> Result<ShardRestoreResult, Error> {
        run_connection_shard_restore(&mut self.db, req)
    }

    fn kill_local_backup(&self, backup_id: &str) -> Result<bool, Error> {
        self.db.kill_local_backup(backup_id)
    }

    fn backup_acquire_lock(
        &self,
        dest: &coordinator_sql::BackupDestination,
    ) -> Result<Box<dyn Send + Sync>, Error> {
        let guard = self.db.backup_acquire_lock(dest)?;
        Ok(Box::new(guard))
    }

    fn backup_write_manifest(
        &self,
        dest: &coordinator_sql::BackupDestination,
        rel_path: &str,
        bytes: &[u8],
    ) -> Result<(), Error> {
        self.db.backup_write_manifest(dest, rel_path, bytes)
    }

    fn backup_read_manifest(
        &self,
        dest: &coordinator_sql::BackupDestination,
        rel_path: &str,
    ) -> Result<Option<Vec<u8>>, Error> {
        self.db.backup_read_manifest(dest, rel_path)
    }

    fn backup_remove_prefix(
        &self,
        dest: &coordinator_sql::BackupDestination,
        rel_prefix: &str,
    ) -> Result<(), Error> {
        self.db.backup_remove_prefix(dest, rel_prefix)
    }
}

/** Execute one [`ShardBackupRequest`] on a local [`Connection`] (shared by coordinator & RPC handler). */
pub(crate) fn run_connection_shard_backup(
    db: &mut Connection,
    req: &ShardBackupRequest,
) -> Result<ShardBackupResult, Error> {
    if !req.current_db.is_empty() && db.current_database() != req.current_db {
        db.execute(&format!("USE {}", quote_identifier(&req.current_db)))?;
    }
    let mut ast = coordinator_sql::parse(&req.canonical_sql)?;
    let Some(coordinator_sql::Statement::Backup(stmt)) = ast.statements.pop() else {
        return Err(Error::new(
            ErrorCode::ProtocolError,
            "expected BACKUP statement in shard backup request",
        ));
    };
    let report = db.execute_shard_backup(
        &stmt,
        &ShardBackupOptions {
            backup_id: req.backup_id.clone(),
            subpath: req.subpath.clone(),
            base_subpath: req.base_subpath.clone(),
        },
    )?;
    Ok(convert_backup_report(report))
}

/** Execute one [`ShardRestoreRequest`] on a local [`Connection`] (shared by coordinator & RPC handler). */
pub(crate) fn run_connection_shard_restore(
    db: &mut Connection,
    req: &ShardRestoreRequest,
) -> Result<ShardRestoreResult, Error> {
    if !req.current_db.is_empty() && db.current_database() != req.current_db {
        db.execute(&format!("USE {}", quote_identifier(&req.current_db)))?;
    }
    let mut ast = coordinator_sql::parse(&req.canonical_sql)?;
    let Some(coordinator_sql::Statement::Restore(stmt)) = ast.statements.pop() else {
        return Err(Error::new(
            ErrorCode::ProtocolError,
            "expected RESTORE statement in shard restore request",
        ));
    };
    let report = db.execute_shard_restore(
        &stmt,
        &ShardRestoreOptions {
            restore_id: req.restore_id.clone(),
            subpaths: req.subpaths.clone(),
            skip_ddl: req.skip_ddl,
        },
    )?;
    Ok(convert_restore_report(report))
}

fn convert_backup_report(report: ShardBackupReport) -> ShardBackupResult {
    ShardBackupResult {
        backup_id: report.backup_id,
        snapshot_lsn: report.snapshot_lsn,
        files_total: report.files_total,
        files_copied: report.files_copied,
        files_reused: report.files_reused,
        bytes_total: report.bytes_total,
        bytes_written: report.bytes_written,
        sequences: report
            .sequences
            .into_iter()
            .map(|s| ShardSequenceState {
                database: s.database,
                name: s.name,
                uuid: s.uuid,
                owned: s.owned,
                owned_by_table: s.owned_by_table,
                owned_by_column: s.owned_by_column,
                create_sql: s.create_sql,
                last_value: s.last_value,
                is_called: s.is_called,
                generation: s.generation,
            })
            .collect(),
    }
}

fn convert_restore_report(report: ShardRestoreReport) -> ShardRestoreResult {
    ShardRestoreResult {
        restore_id: report.restore_id,
        files_copied: report.files_copied,
        bytes_written: report.bytes_written,
    }
}

struct LocalStreamingInsertSink {
    db: Connection,
    prefix: String,
    format: String,
    settings: Vec<Setting>,
    decoder: InsertDecoder,
    rows: Vec<coordinator_fileformat::input::InputRecord>,
    batch_bytes: usize,
    finished: bool,
}

impl RemoteInsertStream for LocalStreamingInsertSink {
    fn send_chunk(&mut self, data: &[u8]) -> Result<(), Error> {
        if data.is_empty() {
            return Ok(());
        }
        if self.decoder.is_binary() {
            return self
                .db
                .query_batch_bytes_with_settings(
                    &self.prefix,
                    &self.format,
                    data,
                    &self.settings,
                    false,
                )
                .map(|_| ());
        }
        let decoded = self.decoder.push(data)?;
        append_insert_rows(
            &mut self.db,
            &self.prefix,
            &self.format,
            &self.settings,
            &mut self.rows,
            &mut self.batch_bytes,
            decoded,
        )
    }

    fn finish(mut self: Box<Self>) -> Result<(), Error> {
        let res = if self.decoder.is_binary() {
            self.db
                .query_batch_bytes_with_settings(
                    &self.prefix,
                    &self.format,
                    &[],
                    &self.settings,
                    true,
                )
                .map(|_| ())
        } else {
            let tail = self.decoder.finish()?;
            append_insert_rows(
                &mut self.db,
                &self.prefix,
                &self.format,
                &self.settings,
                &mut self.rows,
                &mut self.batch_bytes,
                tail,
            )?;
            flush_insert_rows(
                &mut self.db,
                &self.prefix,
                &self.format,
                &self.settings,
                &mut self.rows,
                true,
            )
        };
        self.finished = true;
        if let Err(ref error) = res {
            self.db
                .abort_batch_with_error(&self.prefix, &self.format, error);
        }
        res
    }
}

impl Drop for LocalStreamingInsertSink {
    fn drop(&mut self) {
        if !self.finished {
            self.db.abort_batch();
        }
    }
}

/**
 * Pooled asynchronous native TCP/TLS transport for [`coordinator_cluster::NodeCoordinator`].
 *
 * Keeps up to [`MAX_POOL_PER_NODE`] idle `HELLO_FLAG_LOCAL_ONLY` async sessions per remote
 * endpoint ID, caches TLS client configurations in [`TlsClientCache`], and executes all
 * multi-shard fan-outs (`*_many` and `open_merged_stream`) concurrently on the shared Tokio
 * I/O runtime with zero per-shard OS threads.
 */
pub(crate) struct NativeNodeTransport {
    runtime: tokio::runtime::Handle,
    tls_cache: Arc<TlsClientCache>,
    pools: RwLock<HashMap<String, Arc<NodePool>>>,
}

struct NodePool {
    idle: Mutex<Vec<NativeNodeConn>>,
}

impl NodePool {
    fn new() -> Self {
        Self {
            idle: Mutex::new(Vec::new()),
        }
    }

    fn checkout(&self) -> Option<NativeNodeConn> {
        self.idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
    }

    fn checkin(&self, conn: NativeNodeConn) {
        let mut guard = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.len() < MAX_POOL_PER_NODE {
            guard.push(conn);
        }
    }

    fn clear(&self) {
        self.idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    fn clear_database(&self, db: &str) {
        // Database names are case-sensitive in the catalog; evict only exact matches.
        self.idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|conn| conn.current_db != db);
    }
}

/**
 * Asynchronous batch handle running on the shared Tokio runtime.
 *
 * Dropping the handle before calling [`PendingBatch::wait`] cancels the underlying
 * `JoinSet` task so abandoned shard RPCs do not leak socket work.
 */
struct TokioPendingBatch<T: Send + 'static> {
    rx: Option<oneshot::Receiver<Vec<T>>>,
    task: Option<JoinHandle<()>>,
    count: usize,
    on_abort: Option<Box<dyn Fn(usize) -> T + Send>>,
}

impl<T: Send + 'static> TokioPendingBatch<T> {
    fn ready(items: Vec<T>) -> Self {
        let count = items.len();
        let (tx, rx) = oneshot::channel();
        let _ = tx.send(items);
        Self {
            rx: Some(rx),
            task: None,
            count,
            on_abort: None,
        }
    }

    fn spawn<F>(
        runtime: &tokio::runtime::Handle,
        count: usize,
        on_abort: impl Fn(usize) -> T + Send + 'static,
        fut: F,
    ) -> Self
    where
        F: Future<Output = Vec<T>> + Send + 'static,
    {
        let (tx, rx) = oneshot::channel();
        let task = runtime.spawn(async move {
            let results = fut.await;
            let _ = tx.send(results);
        });
        Self {
            rx: Some(rx),
            task: Some(task),
            count,
            on_abort: Some(Box::new(on_abort)),
        }
    }
}

impl<T: Send + 'static> Drop for TokioPendingBatch<T> {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl<T: Send + 'static> PendingBatch<T> for TokioPendingBatch<T> {
    fn wait(mut self: Box<Self>) -> Vec<T> {
        let result = match self.rx.take().and_then(|rx| rx.blocking_recv().ok()) {
            Some(results) => results,
            None => match self.on_abort.take() {
                Some(make_err) => (0..self.count).map(make_err).collect(),
                None => Vec::new(),
            },
        };
        self.task = None;
        result
    }
}

/** Run `items` concurrently on a Tokio [`JoinSet`] and return outputs in original input order. */
async fn run_ordered_join_set<I, T, F, Fut, E>(items: Vec<I>, f: F, on_join_err: E) -> Vec<T>
where
    I: Send + 'static,
    T: Send + 'static,
    F: Fn(I) -> Fut,
    Fut: Future<Output = T> + Send + 'static,
    E: Fn(usize, String) -> T,
{
    let count = items.len();
    if count == 0 {
        return Vec::new();
    }
    let mut set = JoinSet::new();
    for (idx, item) in items.into_iter().enumerate() {
        let fut = f(item);
        set.spawn(async move { (idx, fut.await) });
    }
    let mut slots: Vec<Option<T>> = (0..count).map(|_| None).collect();
    let mut join_err_msg: Option<String> = None;
    while let Some(joined) = set.join_next().await {
        match joined {
            Ok((idx, value)) => {
                if idx < slots.len() {
                    slots[idx] = Some(value);
                }
            }
            Err(err) => {
                if join_err_msg.is_none() {
                    join_err_msg = Some(err.to_string());
                }
            }
        }
    }
    let fallback_msg = join_err_msg.unwrap_or_else(|| "cluster RPC task aborted".to_owned());
    slots
        .into_iter()
        .enumerate()
        .map(|(idx, slot)| slot.unwrap_or_else(|| on_join_err(idx, fallback_msg.clone())))
        .collect()
}

impl NativeNodeTransport {
    /** Create an async node transport bound to the shared server Tokio runtime handle. */
    pub(crate) fn new(runtime: tokio::runtime::Handle) -> Self {
        Self {
            runtime,
            tls_cache: Arc::new(TlsClientCache::default()),
            pools: RwLock::new(HashMap::new()),
        }
    }

    fn pool(&self, node_id: &str) -> Arc<NodePool> {
        if let Some(pool) = self
            .pools
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(node_id)
            .cloned()
        {
            return pool;
        }
        let mut guard = self.pools.write().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(
            guard
                .entry(node_id.to_owned())
                .or_insert_with(|| Arc::new(NodePool::new())),
        )
    }

    async fn acquire_async(
        &self,
        endpoint: &NodeEndpoint,
    ) -> Result<(Arc<NodePool>, NativeNodeConn, bool), Error> {
        let pool = self.pool(&endpoint.id);
        if let Some(conn) = pool.checkout() {
            return Ok((pool, conn, true));
        }
        let conn = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
        Ok((pool, conn, false))
    }

    async fn probe_status_async(&self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        let res = conn.probe_status_async(endpoint).await;
        match res {
            Ok(info) => {
                pool.checkin(conn);
                Ok(info)
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let info = fresh.probe_status_async(endpoint).await?;
                pool.checkin(fresh);
                Ok(info)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn query_async(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<QueryResult, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        let mut db_switch_failed = false;
        let res = match conn.ensure_database_async(current_db, endpoint).await {
            Ok(()) => conn.query_async(sql, settings, identity, endpoint).await,
            Err(err) => {
                db_switch_failed = true;
                Err(err)
            }
        };
        match res {
            Ok(result) => {
                pool.checkin(conn);
                Ok(result)
            }
            // Only retry a potentially mutating query if the stale socket failed before the
            // statement payload was sent (or during the idempotent `USE` prelude).
            Err(_)
                if from_pool
                    && (conn.last_write_failed
                        || (db_switch_failed && conn.last_stale_retryable)) =>
            {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.ensure_database_async(current_db, endpoint).await?;
                let result = fresh.query_async(sql, settings, identity, endpoint).await?;
                pool.checkin(fresh);
                Ok(result)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn open_query_stream_async(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<(Arc<NodePool>, NativeNodeConn, Vec<String>, Vec<DataType>), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        let opened = match conn.ensure_database_async(current_db, endpoint).await {
            Ok(()) => {
                conn.begin_query_stream_async(sql, settings, identity, endpoint)
                    .await
            }
            Err(err) => Err(err),
        };
        match opened {
            Ok((columns, types)) => Ok((pool, conn, columns, types)),
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.ensure_database_async(current_db, endpoint).await?;
                let (columns, types) = fresh
                    .begin_query_stream_async(sql, settings, identity, endpoint)
                    .await?;
                Ok((pool, fresh, columns, types))
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn table_stats_async(
        &self,
        endpoint: &NodeEndpoint,
        db: &str,
        table: &str,
    ) -> Result<Option<TableStatsSnapshot>, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.table_stats_async(db, table, endpoint).await {
            Ok(stats) => {
                pool.checkin(conn);
                Ok(stats)
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let stats = fresh.table_stats_async(db, table, endpoint).await?;
                pool.checkin(fresh);
                Ok(stats)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn shuffle_prepare_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &ShufflePrepareRequest,
    ) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.shuffle_prepare_async(req, endpoint).await {
            Ok(()) => {
                pool.checkin(conn);
                Ok(())
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.shuffle_prepare_async(req, endpoint).await?;
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn dag_stage_scatter_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &DagStageScatterRequest,
    ) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        // Do NOT send `USE <db>` before `REQUEST_DAG_STAGE_SCATTER`: the worker must first
        // execute `wait_for_catalog_version(req.catalog_version)` before switching databases.
        let res = conn.dag_stage_scatter_async(req, endpoint).await;
        match res {
            Ok(()) => {
                if !req.current_db.is_empty() {
                    conn.current_db = req.current_db.clone();
                }
                pool.checkin(conn);
                Ok(())
            }
            // Never retry scatter after the peer may have started pushing blocks (would duplicate rows).
            Err(_) if from_pool && conn.last_write_failed => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.dag_stage_scatter_async(req, endpoint).await?;
                if !req.current_db.is_empty() {
                    fresh.current_db = req.current_db.clone();
                }
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    conn.current_db.clear();
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn open_dag_stage_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &DagStageStreamRequest,
    ) -> Result<(Arc<NodePool>, NativeNodeConn, Vec<String>, Vec<DataType>), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        // Worker switches to `req.current_db` after `wait_for_catalog_version(req.catalog_version)`.
        let opened = conn.begin_dag_stage_async(req, endpoint).await;
        match opened {
            Ok((columns, types)) => {
                if !req.current_db.is_empty() {
                    conn.current_db = req.current_db.clone();
                }
                Ok((pool, conn, columns, types))
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let (columns, types) = fresh.begin_dag_stage_async(req, endpoint).await?;
                if !req.current_db.is_empty() {
                    fresh.current_db = req.current_db.clone();
                }
                Ok((pool, fresh, columns, types))
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    conn.current_db.clear();
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn shuffle_abort_async(
        &self,
        endpoint: &NodeEndpoint,
        exchange_id: u128,
        reason: &str,
    ) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn
            .shuffle_abort_async(exchange_id, reason, endpoint)
            .await
        {
            Ok(()) => {
                pool.checkin(conn);
                Ok(())
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh
                    .shuffle_abort_async(exchange_id, reason, endpoint)
                    .await?;
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn tx_begin_async(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        read_only: bool,
        current_db: &str,
        idle_timeout_ms: u64,
    ) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn
            .tx_begin_async(gtx_id, read_only, current_db, idle_timeout_ms, endpoint)
            .await
        {
            Ok(()) => {
                pool.checkin(conn);
                Ok(())
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh
                    .tx_begin_async(gtx_id, read_only, current_db, idle_timeout_ms, endpoint)
                    .await?;
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn tx_query_async(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<QueryResult, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn
            .tx_query_async(gtx_id, current_db, sql, settings, identity, endpoint)
            .await
        {
            Ok(res) => {
                pool.checkin(conn);
                Ok(res)
            }
            Err(_) if from_pool && conn.last_write_failed => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let res = fresh
                    .tx_query_async(gtx_id, current_db, sql, settings, identity, endpoint)
                    .await?;
                pool.checkin(fresh);
                Ok(res)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn open_tx_query_stream_async(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<(Arc<NodePool>, NativeNodeConn, Vec<String>, Vec<DataType>), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn
            .begin_tx_query_stream_async(gtx_id, current_db, sql, settings, identity, endpoint)
            .await
        {
            Ok((columns, types)) => Ok((pool, conn, columns, types)),
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let (columns, types) = fresh
                    .begin_tx_query_stream_async(
                        gtx_id, current_db, sql, settings, identity, endpoint,
                    )
                    .await?;
                Ok((pool, fresh, columns, types))
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn begin_tx_insert_async(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<(Arc<NodePool>, NativeNodeConn), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn
            .begin_tx_insert_async(
                gtx_id, current_db, prefix, format, settings, identity, endpoint,
            )
            .await
        {
            Ok(()) => Ok((pool, conn)),
            Err(_) if from_pool && conn.last_write_failed => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh
                    .begin_tx_insert_async(
                        gtx_id, current_db, prefix, format, settings, identity, endpoint,
                    )
                    .await?;
                Ok((pool, fresh))
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn tx_savepoint_async(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        op: TxSavepointOp,
        name: &str,
    ) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.tx_savepoint_async(gtx_id, op, name, endpoint).await {
            Ok(()) => {
                pool.checkin(conn);
                Ok(())
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.tx_savepoint_async(gtx_id, op, name, endpoint).await?;
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn tx_prepare_async(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        timeout_ms: u64,
    ) -> Result<bool, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.tx_prepare_async(gtx_id, timeout_ms, endpoint).await {
            Ok(dirty) => {
                pool.checkin(conn);
                Ok(dirty)
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let dirty = fresh.tx_prepare_async(gtx_id, timeout_ms, endpoint).await?;
                pool.checkin(fresh);
                Ok(dirty)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn tx_commit_async(&self, endpoint: &NodeEndpoint, gtx_id: u128) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.tx_commit_async(gtx_id, endpoint).await {
            Ok(()) => {
                pool.checkin(conn);
                Ok(())
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.tx_commit_async(gtx_id, endpoint).await?;
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn tx_abort_async(&self, endpoint: &NodeEndpoint, gtx_id: u128) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.tx_abort_async(gtx_id, endpoint).await {
            Ok(()) => {
                pool.checkin(conn);
                Ok(())
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.tx_abort_async(gtx_id, endpoint).await?;
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn backup_shard_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &ShardBackupRequest,
    ) -> Result<ShardBackupResult, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.backup_shard_async(req, endpoint).await {
            Ok(report) => {
                if !req.current_db.is_empty() {
                    conn.current_db = req.current_db.clone();
                }
                pool.checkin(conn);
                Ok(report)
            }
            Err(_) if from_pool && conn.last_write_failed => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let report = fresh.backup_shard_async(req, endpoint).await?;
                if !req.current_db.is_empty() {
                    fresh.current_db = req.current_db.clone();
                }
                pool.checkin(fresh);
                Ok(report)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    conn.current_db.clear();
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn restore_shard_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &ShardRestoreRequest,
    ) -> Result<ShardRestoreResult, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.restore_shard_async(req, endpoint).await {
            Ok(report) => {
                if !req.current_db.is_empty() {
                    conn.current_db = req.current_db.clone();
                }
                pool.checkin(conn);
                Ok(report)
            }
            Err(_) if from_pool && conn.last_write_failed => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let report = fresh.restore_shard_async(req, endpoint).await?;
                if !req.current_db.is_empty() {
                    fresh.current_db = req.current_db.clone();
                }
                pool.checkin(fresh);
                Ok(report)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    conn.current_db.clear();
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn kill_backup_async(
        &self,
        endpoint: &NodeEndpoint,
        backup_id: &str,
    ) -> Result<bool, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.kill_backup_async(backup_id, endpoint).await {
            Ok(cancelled) => {
                pool.checkin(conn);
                Ok(cancelled)
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let cancelled = fresh.kill_backup_async(backup_id, endpoint).await?;
                pool.checkin(fresh);
                Ok(cancelled)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn search_term_stats_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &SearchTermStatsRequest,
    ) -> Result<SearchTermStatsResponse, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.search_term_stats_async(req, endpoint).await {
            Ok(resp) => {
                pool.checkin(conn);
                Ok(resp)
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let resp = fresh.search_term_stats_async(req, endpoint).await?;
                pool.checkin(fresh);
                Ok(resp)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn search_scatter_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &SearchScatterRequest,
    ) -> Result<SearchScatterResponse, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.search_scatter_async(req, endpoint).await {
            Ok(resp) => {
                pool.checkin(conn);
                Ok(resp)
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let resp = fresh.search_scatter_async(req, endpoint).await?;
                pool.checkin(fresh);
                Ok(resp)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn fetch_by_locator_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &FetchByLocatorRequest,
    ) -> Result<FetchByLocatorResponse, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.fetch_by_locator_async(req, endpoint).await {
            Ok(resp) => {
                pool.checkin(conn);
                Ok(resp)
            }
            // Only retry a releasing Phase-2 fetch on a fresh socket if the stale socket
            // failed before transmitting the request frame; never retry after the peer
            // may have already consumed and removed the snapshot lease.
            Err(_)
                if from_pool
                    && (conn.last_write_failed
                        || (!req.release_snapshot && conn.last_stale_retryable)) =>
            {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let resp = fresh.fetch_by_locator_async(req, endpoint).await?;
                pool.checkin(fresh);
                Ok(resp)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn release_search_snapshot_async(
        &self,
        endpoint: &NodeEndpoint,
        snapshot_token: u64,
    ) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn
            .release_search_snapshot_async(snapshot_token, endpoint)
            .await
        {
            Ok(()) => {
                pool.checkin(conn);
                Ok(())
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh
                    .release_search_snapshot_async(snapshot_token, endpoint)
                    .await?;
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    async fn begin_insert_async(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<(Arc<NodePool>, NativeNodeConn), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        let started = match conn.ensure_database_async(current_db, endpoint).await {
            Ok(()) => {
                conn.begin_insert_async(prefix, format, settings, identity, endpoint)
                    .await
            }
            Err(err) => Err(err),
        };
        match started {
            Ok(()) => Ok((pool, conn)),
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.ensure_database_async(current_db, endpoint).await?;
                fresh
                    .begin_insert_async(prefix, format, settings, identity, endpoint)
                    .await?;
                Ok((pool, fresh))
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    fn spawn_result_stream(
        &self,
        pool: Arc<NodePool>,
        conn: NativeNodeConn,
        columns: Vec<String>,
        types: Vec<DataType>,
        timeout: Duration,
        label: String,
    ) -> Box<dyn RemoteResultStream> {
        self.spawn_result_stream_inner(pool, conn, columns, types, timeout, label, None)
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_result_stream_inner(
        &self,
        pool: Arc<NodePool>,
        mut conn: NativeNodeConn,
        columns: Vec<String>,
        types: Vec<DataType>,
        timeout: Duration,
        label: String,
        wire_bytes: Option<Arc<AtomicU64>>,
    ) -> Box<dyn RemoteResultStream> {
        let schema = Arc::new(BlockSchema::new(types.clone()));
        let reader_schema = Arc::clone(&schema);
        let reader_types = types.clone();
        let reader_wire_bytes = wire_bytes.clone();
        let (tx, rx) = mpsc::channel::<Result<Block, Error>>(RESULT_STREAM_CHANNEL_CAPACITY);
        let task = self.runtime.spawn(async move {
            loop {
                match read_next_stream_block(
                    &mut conn,
                    &reader_schema,
                    &reader_types,
                    timeout,
                    &label,
                )
                .await
                {
                    Ok(Some((block, frame_bytes))) => {
                        if let Some(ref counter) = reader_wire_bytes {
                            counter.fetch_add(frame_bytes, Ordering::Relaxed);
                        }
                        if tx.send(Ok(block)).await.is_err() {
                            return;
                        }
                    }
                    Ok(None) => {
                        pool.checkin(conn);
                        return;
                    }
                    Err((err, reusable)) => {
                        if reusable {
                            pool.checkin(conn);
                        }
                        let _ = tx.send(Err(err)).await;
                        return;
                    }
                }
            }
        });
        Box::new(NativeResultStream {
            rx,
            task: Some(task),
            columns,
            types,
            schema,
            wire_bytes,
            done: false,
        })
    }
}

impl NodeTransport for NativeNodeTransport {
    fn probe_status(&self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
        self.runtime.block_on(self.probe_status_async(endpoint))
    }

    fn query(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        self.runtime
            .block_on(self.query_async(endpoint, current_db, sql, settings, None))
    }

    fn query_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<QueryResult, Error> {
        self.runtime
            .block_on(self.query_async(endpoint, current_db, sql, settings, identity))
    }

    fn query_stream(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        self.query_stream_with_identity(endpoint, current_db, sql, settings, None)
    }

    fn query_stream_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        let (pool, conn, columns, types) = self.runtime.block_on(
            self.open_query_stream_async(endpoint, current_db, sql, settings, identity),
        )?;
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        Ok(self.spawn_result_stream(
            pool,
            conn,
            columns,
            types,
            endpoint_timeout(endpoint),
            label,
        ))
    }

    fn table_stats(
        &self,
        endpoint: &NodeEndpoint,
        db: &str,
        table: &str,
    ) -> Result<Option<TableStatsSnapshot>, Error> {
        self.runtime
            .block_on(self.table_stats_async(endpoint, db, table))
    }

    fn supports_shuffle(&self) -> bool {
        true
    }

    fn supports_distributed_tx(&self) -> bool {
        true
    }

    fn supports_search_rpc(&self) -> bool {
        true
    }

    fn search_term_stats(
        &self,
        endpoint: &NodeEndpoint,
        req: &SearchTermStatsRequest,
    ) -> Result<SearchTermStatsResponse, Error> {
        self.runtime
            .block_on(self.search_term_stats_async(endpoint, req))
    }

    fn search_scatter(
        &self,
        endpoint: &NodeEndpoint,
        req: &SearchScatterRequest,
    ) -> Result<SearchScatterResponse, Error> {
        self.runtime
            .block_on(self.search_scatter_async(endpoint, req))
    }

    fn fetch_by_locator(
        &self,
        endpoint: &NodeEndpoint,
        req: &FetchByLocatorRequest,
    ) -> Result<FetchByLocatorResponse, Error> {
        self.runtime
            .block_on(self.fetch_by_locator_async(endpoint, req))
    }

    fn release_search_snapshot(
        &self,
        endpoint: &NodeEndpoint,
        snapshot_token: u64,
    ) -> Result<(), Error> {
        self.runtime
            .block_on(self.release_search_snapshot_async(endpoint, snapshot_token))
    }

    fn start_search_term_stats_many(
        self: Arc<Self>,
        requests: Vec<ShardTermStatsFallbackRequest>,
    ) -> Box<dyn PendingBatch<(ShardFallbackOutcome<SearchTermStatsResponse>, u64)>> {
        if requests.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = requests.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| {
                (
                    ShardFallbackOutcome {
                        result: Err(Error::internal("search term stats batch aborted")),
                        failed: Vec::new(),
                        answered_index: None,
                        answered_id: None,
                    },
                    0,
                )
            },
            run_ordered_join_set(
                requests,
                move |req| {
                    let transport = Arc::clone(&self);
                    async move {
                        let t0 = Instant::now();
                        let mut failed = Vec::new();
                        for (idx, ep) in req.candidates.iter().enumerate() {
                            match transport.search_term_stats_async(ep, &req.request).await {
                                Ok(resp) => {
                                    let ns =
                                        t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                                    return (
                                        ShardFallbackOutcome {
                                            result: Ok(Some(resp)),
                                            failed,
                                            answered_index: Some(idx),
                                            answered_id: Some(ep.id.clone()),
                                        },
                                        ns,
                                    );
                                }
                                Err(err) if is_missing_object_error(&err) => {
                                    let ns =
                                        t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                                    return (
                                        ShardFallbackOutcome {
                                            result: Ok(None),
                                            failed,
                                            answered_index: Some(idx),
                                            answered_id: Some(ep.id.clone()),
                                        },
                                        ns,
                                    );
                                }
                                Err(err) => {
                                    if !is_transport_error(&err) {
                                        let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX))
                                            as u64;
                                        return (
                                            ShardFallbackOutcome {
                                                result: Err(err),
                                                failed,
                                                answered_index: Some(idx),
                                                answered_id: Some(ep.id.clone()),
                                            },
                                            ns,
                                        );
                                    }
                                    transport.on_node_offline(&ep.id);
                                    failed.push((ep.id.clone(), err));
                                }
                            }
                        }
                        let last_err = failed.last().map(|(_, e)| e.clone()).unwrap_or_else(|| {
                            Error::new(
                                ErrorCode::IoError,
                                format!("all members of shard '{}' are unavailable", req.shard_id),
                            )
                        });
                        let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                        (
                            ShardFallbackOutcome {
                                result: Err(last_err),
                                failed,
                                answered_index: None,
                                answered_id: None,
                            },
                            ns,
                        )
                    }
                },
                |_, msg| {
                    (
                        ShardFallbackOutcome {
                            result: Err(Error::internal(format!(
                                "search term stats task failed: {msg}"
                            ))),
                            failed: Vec::new(),
                            answered_index: None,
                            answered_id: None,
                        },
                        0,
                    )
                },
            ),
        ))
    }

    fn start_search_scatter_many(
        self: Arc<Self>,
        requests: Vec<ShardSearchScatterFallbackRequest>,
    ) -> Box<dyn PendingBatch<(ShardFallbackOutcome<SearchScatterResponse>, u64)>> {
        if requests.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = requests.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| {
                (
                    ShardFallbackOutcome {
                        result: Err(Error::internal("search scatter batch aborted")),
                        failed: Vec::new(),
                        answered_index: None,
                        answered_id: None,
                    },
                    0,
                )
            },
            run_ordered_join_set(
                requests,
                move |req| {
                    let transport = Arc::clone(&self);
                    async move {
                        let t0 = Instant::now();
                        let mut failed = Vec::new();
                        for (idx, ep) in req.candidates.iter().enumerate() {
                            match transport.search_scatter_async(ep, &req.request).await {
                                Ok(resp) => {
                                    let ns =
                                        t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                                    return (
                                        ShardFallbackOutcome {
                                            result: Ok(Some(resp)),
                                            failed,
                                            answered_index: Some(idx),
                                            answered_id: Some(ep.id.clone()),
                                        },
                                        ns,
                                    );
                                }
                                Err(err) if is_missing_object_error(&err) => {
                                    let ns =
                                        t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                                    return (
                                        ShardFallbackOutcome {
                                            result: Ok(None),
                                            failed,
                                            answered_index: Some(idx),
                                            answered_id: Some(ep.id.clone()),
                                        },
                                        ns,
                                    );
                                }
                                Err(err) => {
                                    if !is_transport_error(&err) {
                                        let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX))
                                            as u64;
                                        return (
                                            ShardFallbackOutcome {
                                                result: Err(err),
                                                failed,
                                                answered_index: Some(idx),
                                                answered_id: Some(ep.id.clone()),
                                            },
                                            ns,
                                        );
                                    }
                                    transport.on_node_offline(&ep.id);
                                    failed.push((ep.id.clone(), err));
                                }
                            }
                        }
                        let last_err = failed.last().map(|(_, e)| e.clone()).unwrap_or_else(|| {
                            Error::new(
                                ErrorCode::IoError,
                                format!("all members of shard '{}' are unavailable", req.shard_id),
                            )
                        });
                        let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                        (
                            ShardFallbackOutcome {
                                result: Err(last_err),
                                failed,
                                answered_index: None,
                                answered_id: None,
                            },
                            ns,
                        )
                    }
                },
                |_, msg| {
                    (
                        ShardFallbackOutcome {
                            result: Err(Error::internal(format!(
                                "search scatter task failed: {msg}"
                            ))),
                            failed: Vec::new(),
                            answered_index: None,
                            answered_id: None,
                        },
                        0,
                    )
                },
            ),
        ))
    }

    fn start_fetch_by_locator_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, FetchByLocatorRequest)>,
    ) -> Box<dyn PendingBatch<(Result<FetchByLocatorResponse, Error>, u64)>> {
        if tasks.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = tasks.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| (Err(Error::internal("fetch by locator batch aborted")), 0),
            run_ordered_join_set(
                tasks,
                move |(ep, req)| {
                    let transport = Arc::clone(&self);
                    async move {
                        let t0 = Instant::now();
                        let res = transport.fetch_by_locator_async(&ep, &req).await;
                        if let Err(ref err) = res
                            && is_transport_error(err)
                        {
                            transport.on_node_offline(&ep.id);
                        }
                        let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                        (res, ns)
                    }
                },
                |_, msg| {
                    (
                        Err(Error::internal(format!(
                            "fetch by locator task failed: {msg}"
                        ))),
                        0,
                    )
                },
            ),
        ))
    }

    fn release_search_snapshot_many(self: Arc<Self>, targets: Vec<(NodeEndpoint, u64)>) {
        if targets.is_empty() {
            return;
        }
        // Fire-and-forget on the async I/O runtime so Drop paths (SearchLeaseGuard on early
        // exit, cancellation, or error) never block synchronously waiting on unresponsive peers.
        for (ep, snapshot_token) in targets {
            let transport = Arc::clone(&self);
            self.runtime.spawn(async move {
                let _ = transport
                    .release_search_snapshot_async(&ep, snapshot_token)
                    .await;
            });
        }
    }

    fn shuffle_prepare(
        &self,
        endpoint: &NodeEndpoint,
        req: &ShufflePrepareRequest,
    ) -> Result<(), Error> {
        self.runtime
            .block_on(self.shuffle_prepare_async(endpoint, req))
    }

    fn dag_stage_scatter(
        &self,
        endpoint: &NodeEndpoint,
        req: &DagStageScatterRequest,
    ) -> Result<(), Error> {
        self.runtime
            .block_on(self.dag_stage_scatter_async(endpoint, req))
    }

    fn open_shuffle_push(
        &self,
        endpoint: &NodeEndpoint,
        exchange_id: u128,
        input_idx: u16,
        sender_id: &str,
    ) -> Result<Box<dyn ShufflePushSink>, Error> {
        let (pool, conn, from_pool) = self.runtime.block_on(self.acquire_async(endpoint))?;
        let (cmd_tx, cmd_rx) = mpsc::channel::<ShufflePushCmd>(SHUFFLE_PUSH_CHANNEL_CAPACITY);
        let (result_tx, result_rx) = oneshot::channel::<Result<(), Error>>();
        let endpoint_owned = endpoint.clone();
        let tls_cache = Arc::clone(&self.tls_cache);
        let sender_id = sender_id.to_owned();
        let task = self.runtime.spawn(run_shuffle_push_writer(
            pool,
            conn,
            from_pool,
            endpoint_owned,
            tls_cache,
            exchange_id,
            input_idx,
            sender_id,
            cmd_rx,
            result_tx,
        ));
        Ok(Box::new(NativeShufflePushSink {
            cmd_tx: Some(cmd_tx),
            result_rx: Some(result_rx),
            task: Some(task),
        }))
    }

    fn dag_stage_stream(
        &self,
        endpoint: &NodeEndpoint,
        req: &DagStageStreamRequest,
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        let (pool, conn, columns, types) = self
            .runtime
            .block_on(self.open_dag_stage_async(endpoint, req))?;
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        Ok(self.spawn_result_stream(
            pool,
            conn,
            columns,
            types,
            endpoint_timeout(endpoint),
            label,
        ))
    }

    fn shuffle_abort(
        &self,
        endpoint: &NodeEndpoint,
        exchange_id: u128,
        reason: &str,
    ) -> Result<(), Error> {
        self.runtime
            .block_on(self.shuffle_abort_async(endpoint, exchange_id, reason))
    }

    fn tx_begin(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        read_only: bool,
        current_db: &str,
        idle_timeout_ms: u64,
    ) -> Result<(), Error> {
        self.runtime.block_on(self.tx_begin_async(
            endpoint,
            gtx_id,
            read_only,
            current_db,
            idle_timeout_ms,
        ))
    }

    fn tx_query(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        self.runtime
            .block_on(self.tx_query_async(endpoint, gtx_id, current_db, sql, settings, None))
    }

    fn tx_query_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<QueryResult, Error> {
        self.runtime
            .block_on(self.tx_query_async(endpoint, gtx_id, current_db, sql, settings, identity))
    }

    fn tx_query_stream(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        self.tx_query_stream_with_identity(endpoint, gtx_id, current_db, sql, settings, None)
    }

    fn tx_query_stream_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        let (pool, conn, columns, types) = self.runtime.block_on(
            self.open_tx_query_stream_async(endpoint, gtx_id, current_db, sql, settings, identity),
        )?;
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        Ok(self.spawn_result_stream(
            pool,
            conn,
            columns,
            types,
            endpoint_timeout(endpoint),
            label,
        ))
    }

    fn tx_begin_insert(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteInsertStream>, Error> {
        self.tx_begin_insert_with_identity(
            endpoint, gtx_id, current_db, prefix, format, settings, None,
        )
    }

    fn tx_begin_insert_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<Box<dyn RemoteInsertStream>, Error> {
        let (pool, conn) = self.runtime.block_on(self.begin_tx_insert_async(
            endpoint, gtx_id, current_db, prefix, format, settings, identity,
        ))?;
        Ok(Box::new(NativeInsertStream {
            runtime: self.runtime.clone(),
            pool,
            conn: Some(conn),
            timeout: endpoint_timeout(endpoint),
            label: format!("{} ({})", endpoint.id, endpoint.address),
            broken: false,
        }))
    }

    fn tx_savepoint(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        op: TxSavepointOp,
        name: &str,
    ) -> Result<(), Error> {
        self.runtime
            .block_on(self.tx_savepoint_async(endpoint, gtx_id, op, name))
    }

    fn tx_prepare(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        timeout_ms: u64,
    ) -> Result<bool, Error> {
        self.runtime
            .block_on(self.tx_prepare_async(endpoint, gtx_id, timeout_ms))
    }

    fn tx_commit(&self, endpoint: &NodeEndpoint, gtx_id: u128) -> Result<(), Error> {
        self.runtime
            .block_on(self.tx_commit_async(endpoint, gtx_id))
    }

    fn tx_abort(&self, endpoint: &NodeEndpoint, gtx_id: u128) -> Result<(), Error> {
        self.runtime.block_on(self.tx_abort_async(endpoint, gtx_id))
    }

    fn start_tx_begin_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        gtx_id: u128,
        read_only: bool,
        current_db: String,
        idle_timeout_ms: u64,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        if targets.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = targets.len();
        let runtime = self.runtime.clone();
        let current_db = Arc::new(current_db);
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("tx_begin batch aborted")),
            run_ordered_join_set(
                targets,
                move |ep| {
                    let transport = Arc::clone(&self);
                    let current_db = Arc::clone(&current_db);
                    async move {
                        transport
                            .tx_begin_async(&ep, gtx_id, read_only, &current_db, idle_timeout_ms)
                            .await
                    }
                },
                |_, msg| Err(Error::internal(format!("tx_begin task failed: {msg}"))),
            ),
        ))
    }

    fn start_tx_query_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, u128, String, String, Vec<Setting>)>,
    ) -> Box<dyn PendingBatch<Result<QueryResult, Error>>> {
        self.start_tx_query_many_with_identity(tasks, None)
    }

    fn start_tx_query_many_with_identity(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, u128, String, String, Vec<Setting>)>,
        identity: Option<coordinator::ExecutionIdentity>,
    ) -> Box<dyn PendingBatch<Result<QueryResult, Error>>> {
        if tasks.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = tasks.len();
        let runtime = self.runtime.clone();
        let identity = Arc::new(identity);
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("tx_query batch aborted")),
            run_ordered_join_set(
                tasks,
                move |(ep, gtx_id, db, sql, settings)| {
                    let transport = Arc::clone(&self);
                    let identity = Arc::clone(&identity);
                    async move {
                        transport
                            .tx_query_async(
                                &ep,
                                gtx_id,
                                &db,
                                &sql,
                                &settings,
                                identity.as_ref().as_ref(),
                            )
                            .await
                    }
                },
                |_, msg| Err(Error::internal(format!("tx_query task failed: {msg}"))),
            ),
        ))
    }

    fn start_tx_savepoint_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        gtx_id: u128,
        op: TxSavepointOp,
        name: String,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        if targets.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = targets.len();
        let runtime = self.runtime.clone();
        let name = Arc::new(name);
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("tx_savepoint batch aborted")),
            run_ordered_join_set(
                targets,
                move |ep| {
                    let transport = Arc::clone(&self);
                    let name = Arc::clone(&name);
                    async move { transport.tx_savepoint_async(&ep, gtx_id, op, &name).await }
                },
                |_, msg| Err(Error::internal(format!("tx_savepoint task failed: {msg}"))),
            ),
        ))
    }

    fn start_tx_prepare_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        gtx_id: u128,
        timeout_ms: u64,
    ) -> Box<dyn PendingBatch<Result<bool, Error>>> {
        if targets.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = targets.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("tx_prepare batch aborted")),
            run_ordered_join_set(
                targets,
                move |ep| {
                    let transport = Arc::clone(&self);
                    async move { transport.tx_prepare_async(&ep, gtx_id, timeout_ms).await }
                },
                |_, msg| Err(Error::internal(format!("tx_prepare task failed: {msg}"))),
            ),
        ))
    }

    fn start_tx_commit_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        gtx_id: u128,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        if targets.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = targets.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("tx_commit batch aborted")),
            run_ordered_join_set(
                targets,
                move |ep| {
                    let transport = Arc::clone(&self);
                    async move { transport.tx_commit_async(&ep, gtx_id).await }
                },
                |_, msg| Err(Error::internal(format!("tx_commit task failed: {msg}"))),
            ),
        ))
    }

    fn start_tx_abort_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        gtx_id: u128,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        if targets.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = targets.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("tx_abort batch aborted")),
            run_ordered_join_set(
                targets,
                move |ep| {
                    let transport = Arc::clone(&self);
                    async move { transport.tx_abort_async(&ep, gtx_id).await }
                },
                |_, msg| Err(Error::internal(format!("tx_abort task failed: {msg}"))),
            ),
        ))
    }

    fn backup_shard(
        &self,
        endpoint: &NodeEndpoint,
        req: &ShardBackupRequest,
    ) -> Result<ShardBackupResult, Error> {
        self.runtime
            .block_on(self.backup_shard_async(endpoint, req))
    }

    fn restore_shard(
        &self,
        endpoint: &NodeEndpoint,
        req: &ShardRestoreRequest,
    ) -> Result<ShardRestoreResult, Error> {
        self.runtime
            .block_on(self.restore_shard_async(endpoint, req))
    }

    fn kill_backup(&self, endpoint: &NodeEndpoint, backup_id: &str) -> Result<bool, Error> {
        self.runtime
            .block_on(self.kill_backup_async(endpoint, backup_id))
    }

    fn start_backup_shard_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, ShardBackupRequest)>,
        on_first_error: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Box<dyn PendingShardStream<Result<ShardBackupResult, Error>>> {
        let (tx, rx) = std::sync::mpsc::channel();
        if tasks.is_empty() {
            return Box::new(ChannelShardStream::new(rx));
        }
        let runtime = self.runtime.clone();
        let transport = Arc::clone(&self);
        runtime.spawn(async move {
            let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let mut set = JoinSet::new();
            for (idx, (ep, req)) in tasks.into_iter().enumerate() {
                let transport = Arc::clone(&transport);
                set.spawn(async move { (idx, transport.backup_shard_async(&ep, &req).await) });
            }
            while let Some(joined) = set.join_next().await {
                let (idx, res) = match joined {
                    Ok(pair) => pair,
                    Err(join_err) => (
                        usize::MAX,
                        Err(Error::internal(format!(
                            "backup_shard task failed: {join_err}"
                        ))),
                    ),
                };
                if res.is_err()
                    && let Some(cb) = on_first_error.as_ref()
                    && !fired.swap(true, Ordering::AcqRel)
                {
                    let cb = Arc::clone(cb);
                    tokio::task::spawn_blocking(move || cb());
                }
                if tx.send((idx, res)).is_err() {
                    break;
                }
            }
        });
        Box::new(ChannelShardStream::new(rx))
    }

    fn start_restore_shard_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, ShardRestoreRequest)>,
        on_first_error: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Box<dyn PendingShardStream<Result<ShardRestoreResult, Error>>> {
        let (tx, rx) = std::sync::mpsc::channel();
        if tasks.is_empty() {
            return Box::new(ChannelShardStream::new(rx));
        }
        let runtime = self.runtime.clone();
        let transport = Arc::clone(&self);
        runtime.spawn(async move {
            let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let mut set = JoinSet::new();
            for (idx, (ep, req)) in tasks.into_iter().enumerate() {
                let transport = Arc::clone(&transport);
                set.spawn(async move { (idx, transport.restore_shard_async(&ep, &req).await) });
            }
            while let Some(joined) = set.join_next().await {
                let (idx, res) = match joined {
                    Ok(pair) => pair,
                    Err(join_err) => (
                        usize::MAX,
                        Err(Error::internal(format!(
                            "restore_shard task failed: {join_err}"
                        ))),
                    ),
                };
                if res.is_err()
                    && let Some(cb) = on_first_error.as_ref()
                    && !fired.swap(true, Ordering::AcqRel)
                {
                    let cb = Arc::clone(cb);
                    tokio::task::spawn_blocking(move || cb());
                }
                if tx.send((idx, res)).is_err() {
                    break;
                }
            }
        });
        Box::new(ChannelShardStream::new(rx))
    }

    fn kill_backup_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        backup_id: String,
    ) -> Vec<Result<bool, Error>> {
        if targets.is_empty() {
            return Vec::new();
        }
        let runtime = self.runtime.clone();
        let backup_id = Arc::new(backup_id);
        runtime.block_on(run_ordered_join_set(
            targets,
            move |ep| {
                let transport = Arc::clone(&self);
                let backup_id = Arc::clone(&backup_id);
                async move { transport.kill_backup_async(&ep, &backup_id).await }
            },
            |_, msg| Err(Error::internal(format!("kill_backup task failed: {msg}"))),
        ))
    }

    fn begin_insert(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteInsertStream>, Error> {
        self.begin_insert_with_identity(endpoint, current_db, prefix, format, settings, None)
    }

    fn begin_insert_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<Box<dyn RemoteInsertStream>, Error> {
        let (pool, conn) = self.runtime.block_on(
            self.begin_insert_async(endpoint, current_db, prefix, format, settings, identity),
        )?;
        Ok(Box::new(NativeInsertStream {
            runtime: self.runtime.clone(),
            pool,
            conn: Some(conn),
            timeout: endpoint_timeout(endpoint),
            label: format!("{} ({})", endpoint.id, endpoint.address),
            broken: false,
        }))
    }

    fn on_node_offline(&self, node_id: &str) {
        if let Some(pool) = self
            .pools
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(node_id)
            .cloned()
        {
            pool.clear();
        }
    }

    fn on_database_dropped(&self, node_id: &str, db: &str) {
        if let Some(pool) = self
            .pools
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(node_id)
            .cloned()
        {
            pool.clear_database(db);
        }
    }

    fn probe_status_many(
        self: Arc<Self>,
        endpoints: Vec<NodeEndpoint>,
    ) -> Vec<Result<NodeStatusInfo, Error>> {
        if endpoints.is_empty() {
            return Vec::new();
        }
        let runtime = self.runtime.clone();
        runtime.block_on(run_ordered_join_set(
            endpoints,
            move |ep| {
                let transport = Arc::clone(&self);
                async move { transport.probe_status_async(&ep).await }
            },
            |_, msg| Err(Error::internal(format!("status probe task failed: {msg}"))),
        ))
    }

    fn start_query_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, String, String, Vec<Setting>)>,
    ) -> Box<dyn PendingBatch<Result<QueryResult, Error>>> {
        self.start_query_many_with_identity(tasks, None)
    }

    fn start_query_many_with_identity(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, String, String, Vec<Setting>)>,
        identity: Option<coordinator::ExecutionIdentity>,
    ) -> Box<dyn PendingBatch<Result<QueryResult, Error>>> {
        if tasks.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = tasks.len();
        let runtime = self.runtime.clone();
        let identity = Arc::new(identity);
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("cluster query batch aborted")),
            run_ordered_join_set(
                tasks,
                move |(ep, db, sql, settings)| {
                    let transport = Arc::clone(&self);
                    let identity = Arc::clone(&identity);
                    async move {
                        transport
                            .query_async(&ep, &db, &sql, &settings, identity.as_ref().as_ref())
                            .await
                    }
                },
                |_, msg| Err(Error::internal(format!("cluster query task failed: {msg}"))),
            ),
        ))
    }

    fn start_query_fallback_many(
        self: Arc<Self>,
        requests: Vec<ShardFallbackRequest>,
    ) -> Box<dyn PendingBatch<ShardFallbackOutcome<QueryResult>>> {
        if requests.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = requests.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| ShardFallbackOutcome {
                result: Err(Error::internal("cluster query fallback batch aborted")),
                failed: Vec::new(),
                answered_index: None,
                answered_id: None,
            },
            run_ordered_join_set(
                requests,
                move |req| {
                    let transport = Arc::clone(&self);
                    async move {
                        let mut failed = Vec::new();
                        for (idx, ep) in req.candidates.iter().enumerate() {
                            let label = format!("{} ({})", ep.id, ep.address);
                            let timeout = endpoint_timeout(ep);
                            let opened = if let Some(gtx_id) = req.gtx_id {
                                transport
                                    .open_tx_query_stream_async(
                                        ep,
                                        gtx_id,
                                        &req.current_db,
                                        &req.sql,
                                        &req.settings,
                                        req.identity.as_ref(),
                                    )
                                    .await
                            } else {
                                transport
                                    .open_query_stream_async(
                                        ep,
                                        &req.current_db,
                                        &req.sql,
                                        &req.settings,
                                        req.identity.as_ref(),
                                    )
                                    .await
                            };
                            let res = match opened {
                                Ok((pool, conn, columns, types)) => {
                                    collect_stream_async(
                                        pool, conn, columns, types, timeout, &label,
                                    )
                                    .await
                                }
                                Err(err) => Err(err),
                            };
                            match res {
                                Ok(result) => {
                                    return ShardFallbackOutcome {
                                        result: Ok(Some(result)),
                                        failed,
                                        answered_index: Some(idx),
                                        answered_id: Some(ep.id.clone()),
                                    };
                                }
                                Err(err) if is_missing_object_error(&err) => {
                                    return ShardFallbackOutcome {
                                        result: Ok(None),
                                        failed,
                                        answered_index: Some(idx),
                                        answered_id: Some(ep.id.clone()),
                                    };
                                }
                                Err(err) => {
                                    if !is_transport_error(&err) {
                                        return ShardFallbackOutcome {
                                            result: Err(err),
                                            failed,
                                            answered_index: Some(idx),
                                            answered_id: Some(ep.id.clone()),
                                        };
                                    }
                                    transport.on_node_offline(&ep.id);
                                    failed.push((ep.id.clone(), err));
                                }
                            }
                        }
                        let last_err = failed.last().map(|(_, e)| e.clone()).unwrap_or_else(|| {
                            Error::new(
                                ErrorCode::IoError,
                                format!("all members of shard '{}' are unavailable", req.shard_id),
                            )
                        });
                        ShardFallbackOutcome {
                            result: Err(last_err),
                            failed,
                            answered_index: None,
                            answered_id: None,
                        }
                    }
                },
                |_, msg| ShardFallbackOutcome {
                    result: Err(Error::internal(format!(
                        "cluster query fallback task failed: {msg}"
                    ))),
                    failed: Vec::new(),
                    answered_index: None,
                    answered_id: None,
                },
            ),
        ))
    }

    fn start_table_stats_many(
        self: Arc<Self>,
        requests: Vec<(NodeEndpoint, String, String)>,
    ) -> Box<dyn PendingBatch<Result<Option<TableStatsSnapshot>, Error>>> {
        if requests.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = requests.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("table stats batch aborted")),
            run_ordered_join_set(
                requests,
                move |(ep, db, table)| {
                    let transport = Arc::clone(&self);
                    async move { transport.table_stats_async(&ep, &db, &table).await }
                },
                |_, msg| Err(Error::internal(format!("table stats task failed: {msg}"))),
            ),
        ))
    }

    fn start_shuffle_prepare_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        req: ShufflePrepareRequest,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        if targets.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = targets.len();
        let runtime = self.runtime.clone();
        let req = Arc::new(req);
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("shuffle prepare batch aborted")),
            run_ordered_join_set(
                targets,
                move |ep| {
                    let transport = Arc::clone(&self);
                    let req = Arc::clone(&req);
                    async move { transport.shuffle_prepare_async(&ep, &req).await }
                },
                |_, msg| {
                    Err(Error::internal(format!(
                        "shuffle prepare task failed: {msg}"
                    )))
                },
            ),
        ))
    }

    fn start_dag_stage_scatter_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, DagStageScatterRequest)>,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        if tasks.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = tasks.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("DAG stage scatter batch aborted")),
            run_ordered_join_set(
                tasks,
                move |(ep, req)| {
                    let transport = Arc::clone(&self);
                    async move { transport.dag_stage_scatter_async(&ep, &req).await }
                },
                |_, msg| {
                    Err(Error::internal(format!(
                        "DAG stage scatter task failed: {msg}"
                    )))
                },
            ),
        ))
    }

    fn start_dag_stage_scatter_many_timed(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, DagStageScatterRequest)>,
    ) -> Box<dyn PendingBatch<(Result<(), Error>, u64)>> {
        if tasks.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = tasks.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| (Err(Error::internal("DAG stage scatter batch aborted")), 0),
            run_ordered_join_set(
                tasks,
                move |(ep, req)| {
                    let transport = Arc::clone(&self);
                    async move {
                        let t0 = Instant::now();
                        let res = transport.dag_stage_scatter_async(&ep, &req).await;
                        let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                        (res, ns)
                    }
                },
                |_, msg| {
                    (
                        Err(Error::internal(format!(
                            "DAG stage scatter task failed: {msg}"
                        ))),
                        0,
                    )
                },
            ),
        ))
    }

    fn open_query_fallback_streams(
        self: Arc<Self>,
        requests: Vec<ShardFallbackRequest>,
    ) -> Vec<ShardFallbackOutcome<Box<dyn RemoteResultStream>>> {
        if requests.is_empty() {
            return Vec::new();
        }
        let runtime = self.runtime.clone();
        runtime.block_on(run_ordered_join_set(
            requests,
            move |req| {
                let transport = Arc::clone(&self);
                async move {
                    let mut failed = Vec::new();
                    for (idx, ep) in req.candidates.iter().enumerate() {
                        let label = format!("{} ({})", ep.id, ep.address);
                        let timeout = endpoint_timeout(ep);
                        let opened = if let Some(gtx_id) = req.gtx_id {
                            transport
                                .open_tx_query_stream_async(
                                    ep,
                                    gtx_id,
                                    &req.current_db,
                                    &req.sql,
                                    &req.settings,
                                    req.identity.as_ref(),
                                )
                                .await
                        } else {
                            transport
                                .open_query_stream_async(
                                    ep,
                                    &req.current_db,
                                    &req.sql,
                                    &req.settings,
                                    req.identity.as_ref(),
                                )
                                .await
                        };
                        match opened {
                            Ok((pool, conn, columns, types)) => {
                                let stream = transport.spawn_result_stream(
                                    pool, conn, columns, types, timeout, label,
                                );
                                return ShardFallbackOutcome {
                                    result: Ok(Some(stream)),
                                    failed,
                                    answered_index: Some(idx),
                                    answered_id: Some(ep.id.clone()),
                                };
                            }
                            Err(err) if is_missing_object_error(&err) => {
                                return ShardFallbackOutcome {
                                    result: Ok(None),
                                    failed,
                                    answered_index: Some(idx),
                                    answered_id: Some(ep.id.clone()),
                                };
                            }
                            Err(err) => {
                                if !is_transport_error(&err) {
                                    return ShardFallbackOutcome {
                                        result: Err(err),
                                        failed,
                                        answered_index: Some(idx),
                                        answered_id: Some(ep.id.clone()),
                                    };
                                }
                                transport.on_node_offline(&ep.id);
                                failed.push((ep.id.clone(), err));
                            }
                        }
                    }
                    let last_err = failed.last().map(|(_, e)| e.clone()).unwrap_or_else(|| {
                        Error::new(
                            ErrorCode::IoError,
                            format!("all members of shard '{}' are unavailable", req.shard_id),
                        )
                    });
                    ShardFallbackOutcome {
                        result: Err(last_err),
                        failed,
                        answered_index: None,
                        answered_id: None,
                    }
                }
            },
            |_, msg| ShardFallbackOutcome {
                result: Err(Error::internal(format!(
                    "open query stream task failed: {msg}"
                ))),
                failed: Vec::new(),
                answered_index: None,
                answered_id: None,
            },
        ))
    }

    fn open_query_fallback_streams_timed(
        self: Arc<Self>,
        requests: Vec<ShardFallbackRequest>,
    ) -> Vec<(ShardFallbackOutcome<Box<dyn RemoteResultStream>>, u64)> {
        if requests.is_empty() {
            return Vec::new();
        }
        let runtime = self.runtime.clone();
        runtime.block_on(run_ordered_join_set(
            requests,
            move |req| {
                let transport = Arc::clone(&self);
                async move {
                    let t0 = Instant::now();
                    let mut failed = Vec::new();
                    for (idx, ep) in req.candidates.iter().enumerate() {
                        let label = format!("{} ({})", ep.id, ep.address);
                        let timeout = endpoint_timeout(ep);
                        let opened = if let Some(gtx_id) = req.gtx_id {
                            transport
                                .open_tx_query_stream_async(
                                    ep,
                                    gtx_id,
                                    &req.current_db,
                                    &req.sql,
                                    &req.settings,
                                    req.identity.as_ref(),
                                )
                                .await
                        } else {
                            transport
                                .open_query_stream_async(
                                    ep,
                                    &req.current_db,
                                    &req.sql,
                                    &req.settings,
                                    req.identity.as_ref(),
                                )
                                .await
                        };
                        match opened {
                            Ok((pool, conn, columns, types)) => {
                                let wire_bytes = Some(Arc::new(AtomicU64::new(0)));
                                let stream = transport.spawn_result_stream_inner(
                                    pool, conn, columns, types, timeout, label, wire_bytes,
                                );
                                let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                                return (
                                    ShardFallbackOutcome {
                                        result: Ok(Some(stream)),
                                        failed,
                                        answered_index: Some(idx),
                                        answered_id: Some(ep.id.clone()),
                                    },
                                    ns,
                                );
                            }
                            Err(err) if is_missing_object_error(&err) => {
                                let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                                return (
                                    ShardFallbackOutcome {
                                        result: Ok(None),
                                        failed,
                                        answered_index: Some(idx),
                                        answered_id: Some(ep.id.clone()),
                                    },
                                    ns,
                                );
                            }
                            Err(err) => {
                                if !is_transport_error(&err) {
                                    let ns =
                                        t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                                    return (
                                        ShardFallbackOutcome {
                                            result: Err(err),
                                            failed,
                                            answered_index: Some(idx),
                                            answered_id: Some(ep.id.clone()),
                                        },
                                        ns,
                                    );
                                }
                                transport.on_node_offline(&ep.id);
                                failed.push((ep.id.clone(), err));
                            }
                        }
                    }
                    let last_err = failed.last().map(|(_, e)| e.clone()).unwrap_or_else(|| {
                        Error::new(
                            ErrorCode::IoError,
                            format!("all members of shard '{}' are unavailable", req.shard_id),
                        )
                    });
                    let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                    (
                        ShardFallbackOutcome {
                            result: Err(last_err),
                            failed,
                            answered_index: None,
                            answered_id: None,
                        },
                        ns,
                    )
                }
            },
            |_, msg| {
                (
                    ShardFallbackOutcome {
                        result: Err(Error::internal(format!(
                            "open query stream task failed: {msg}"
                        ))),
                        failed: Vec::new(),
                        answered_index: None,
                        answered_id: None,
                    },
                    0,
                )
            },
        ))
    }

    fn open_dag_stage_streams(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        req: DagStageStreamRequest,
    ) -> Vec<Result<Box<dyn RemoteResultStream>, Error>> {
        if targets.is_empty() {
            return Vec::new();
        }
        let runtime = self.runtime.clone();
        let req = Arc::new(req);
        runtime.block_on(run_ordered_join_set(
            targets,
            move |ep| {
                let transport = Arc::clone(&self);
                let req = Arc::clone(&req);
                async move {
                    let label = format!("{} ({})", ep.id, ep.address);
                    let timeout = endpoint_timeout(&ep);
                    let (pool, conn, columns, types) =
                        transport.open_dag_stage_async(&ep, &req).await?;
                    Ok(transport.spawn_result_stream(pool, conn, columns, types, timeout, label))
                }
            },
            |_, msg| {
                Err(Error::internal(format!(
                    "DAG stage stream task failed: {msg}"
                )))
            },
        ))
    }

    fn open_dag_stage_streams_timed(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        req: DagStageStreamRequest,
    ) -> Vec<TimedRemoteStream> {
        if targets.is_empty() {
            return Vec::new();
        }
        let runtime = self.runtime.clone();
        let req = Arc::new(req);
        runtime.block_on(run_ordered_join_set(
            targets,
            move |ep| {
                let transport = Arc::clone(&self);
                let req = Arc::clone(&req);
                async move {
                    let t0 = Instant::now();
                    let label = format!("{} ({})", ep.id, ep.address);
                    let timeout = endpoint_timeout(&ep);
                    let res = match transport.open_dag_stage_async(&ep, &req).await {
                        Ok((pool, conn, columns, types)) => {
                            let wire_bytes = Some(Arc::new(AtomicU64::new(0)));
                            Ok(transport.spawn_result_stream_inner(
                                pool, conn, columns, types, timeout, label, wire_bytes,
                            ))
                        }
                        Err(err) => Err(err),
                    };
                    let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                    (res, ns)
                }
            },
            |_, msg| {
                (
                    Err(Error::internal(format!(
                        "DAG stage stream task failed: {msg}"
                    ))),
                    0,
                )
            },
        ))
    }

    fn shuffle_abort_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        exchange_id: u128,
        reason: String,
    ) {
        if targets.is_empty() {
            return;
        }
        // Fire-and-forget on the async I/O runtime so Drop paths (e.g. LIMIT early exit) never
        // block synchronously waiting on unresponsive peers.
        let reason = Arc::new(reason);
        for ep in targets {
            let transport = Arc::clone(&self);
            let reason = Arc::clone(&reason);
            self.runtime.spawn(async move {
                let _ = transport
                    .shuffle_abort_async(&ep, exchange_id, &reason)
                    .await;
            });
        }
    }

    fn open_merged_stream(
        self: Arc<Self>,
        requests: Vec<ShardFallbackRequest>,
        on_node_error: OnNodeError,
        on_event: Arc<dyn Fn(StreamShardEvent) + Send + Sync>,
    ) -> Box<dyn MultiShardStream> {
        let (tx, rx) = mpsc::channel::<MergedStreamItem>(MERGED_STREAM_CHANNEL_CAPACITY);
        let mut tasks = Vec::with_capacity(requests.len());
        for req in requests {
            let tx = tx.clone();
            let transport = Arc::clone(&self);
            let on_event = Arc::clone(&on_event);
            tasks.push(self.runtime.spawn(async move {
                let mut opened: Option<(
                    NodeEndpoint,
                    Arc<NodePool>,
                    NativeNodeConn,
                    Vec<DataType>,
                )> = None;
                let mut last_err: Option<Error> = None;
                for (idx, ep) in req.candidates.iter().enumerate() {
                    let opened_res = if let Some(gtx_id) = req.gtx_id {
                        transport
                            .open_tx_query_stream_async(
                                ep,
                                gtx_id,
                                &req.current_db,
                                &req.sql,
                                &req.settings,
                                req.identity.as_ref(),
                            )
                            .await
                    } else {
                        transport
                            .open_query_stream_async(
                                ep,
                                &req.current_db,
                                &req.sql,
                                &req.settings,
                                req.identity.as_ref(),
                            )
                            .await
                    };
                    match opened_res {
                        Ok((pool, conn, _columns, types)) => {
                            if idx > 0 {
                                on_event(StreamShardEvent::UsedReplica {
                                    shard_id: req.shard_id.clone(),
                                    primary_id: req.primary_id.clone(),
                                    replica_id: ep.id.clone(),
                                });
                            }
                            opened = Some((ep.clone(), pool, conn, types));
                            break;
                        }
                        Err(err) if is_missing_object_error(&err) => {
                            on_event(StreamShardEvent::MissingObject {
                                shard_id: req.shard_id.clone(),
                                member_id: ep.id.clone(),
                                error: err,
                            });
                            return;
                        }
                        Err(err) => {
                            if !is_transport_error(&err) {
                                on_event(StreamShardEvent::OpenFailed {
                                    shard_id: req.shard_id.clone(),
                                    member_id: ep.id.clone(),
                                    error: err.clone(),
                                });
                                let _ = tx.send(MergedStreamItem::Error(err)).await;
                                return;
                            }
                            transport.on_node_offline(&ep.id);
                            on_event(StreamShardEvent::OpenFailed {
                                shard_id: req.shard_id.clone(),
                                member_id: ep.id.clone(),
                                error: err.clone(),
                            });
                            last_err = Some(err);
                        }
                    }
                }
                let Some((ep, pool, mut conn, types)) = opened else {
                    if on_node_error == OnNodeError::Fail {
                        let err = last_err.unwrap_or_else(|| {
                            Error::new(
                                ErrorCode::IoError,
                                format!("all members of shard '{}' are unavailable", req.shard_id),
                            )
                        });
                        let _ = tx.send(MergedStreamItem::Error(err)).await;
                    }
                    return;
                };
                let label = format!("{} ({})", ep.id, ep.address);
                let timeout = endpoint_timeout(&ep);
                let schema = Arc::new(BlockSchema::new(types.clone()));
                loop {
                    match read_next_stream_block(&mut conn, &schema, &types, timeout, &label).await
                    {
                        Ok(Some((block, _))) if block.rows() == 0 => continue,
                        Ok(Some((block, _))) => {
                            if tx.send(MergedStreamItem::Block(block)).await.is_err() {
                                break;
                            }
                        }
                        Ok(None) => {
                            pool.checkin(conn);
                            break;
                        }
                        Err((err, reusable)) => {
                            if reusable {
                                pool.checkin(conn);
                            }
                            let transport_err = !reusable && is_transport_error(&err);
                            if transport_err {
                                transport.on_node_offline(&ep.id);
                            }
                            on_event(StreamShardEvent::MidStreamFailed {
                                shard_id: req.shard_id.clone(),
                                member_id: ep.id,
                                error: err.clone(),
                            });
                            if !transport_err || on_node_error == OnNodeError::Fail {
                                let _ = tx.send(MergedStreamItem::Error(err)).await;
                            }
                            break;
                        }
                    }
                }
            }));
        }
        drop(tx);
        Box::new(AsyncMultiShardStream { rx, tasks })
    }
}

/** Multi-shard merged stream backed by async Tokio tasks pumping one bounded channel. */
struct AsyncMultiShardStream {
    rx: mpsc::Receiver<MergedStreamItem>,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for AsyncMultiShardStream {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl MultiShardStream for AsyncMultiShardStream {
    fn next_item(&mut self) -> Option<MergedStreamItem> {
        self.rx.blocking_recv()
    }
}

/** Local pull adapter exposing [`QueryStream`] as a [`LocalBlockStream`]. */
struct LocalQueryStreamAdapter<'a> {
    stream: Box<dyn QueryStream + 'a>,
}

impl LocalBlockStream for LocalQueryStreamAdapter<'_> {
    fn columns(&self) -> &[String] {
        &self.stream.metadata().columns
    }

    fn types(&self) -> &[DataType] {
        &self.stream.metadata().types
    }

    fn next_block(&mut self) -> Result<Option<Block>, Error> {
        Ok(self.stream.next_block_batch()?.map(|b| b.block))
    }
}

/** Active streaming query cursor pulling decoded columnar [`Block`]s from an async reader task. */
struct NativeResultStream {
    rx: mpsc::Receiver<Result<Block, Error>>,
    task: Option<JoinHandle<()>>,
    columns: Vec<String>,
    types: Vec<DataType>,
    schema: Arc<BlockSchema>,
    wire_bytes: Option<Arc<AtomicU64>>,
    done: bool,
}

impl Drop for NativeResultStream {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl RemoteResultStream for NativeResultStream {
    fn columns(&self) -> &[String] {
        &self.columns
    }

    fn types(&self) -> &[DataType] {
        &self.types
    }

    fn schema(&self) -> Arc<BlockSchema> {
        Arc::clone(&self.schema)
    }

    fn next_block(&mut self) -> Result<Option<Block>, Error> {
        if self.done {
            return Ok(None);
        }
        match self.rx.blocking_recv() {
            Some(Ok(block)) => Ok(Some(block)),
            Some(Err(err)) => {
                self.done = true;
                self.task = None;
                Err(err)
            }
            None => {
                self.done = true;
                self.task = None;
                Ok(None)
            }
        }
    }

    fn wire_bytes_read(&self) -> Option<u64> {
        self.wire_bytes
            .as_ref()
            .map(|bytes| bytes.load(Ordering::Relaxed))
    }
}

/** Command sent from a worker thread to the async shuffle push writer task. */
enum ShufflePushCmd {
    Block(Vec<u8>),
    Finish,
}

/** Persistent async p2p sink pushing compressed columnar wire blocks to one remote shuffle target. */
struct NativeShufflePushSink {
    cmd_tx: Option<mpsc::Sender<ShufflePushCmd>>,
    result_rx: Option<oneshot::Receiver<Result<(), Error>>>,
    task: Option<JoinHandle<()>>,
}

impl Drop for NativeShufflePushSink {
    fn drop(&mut self) {
        self.cmd_tx = None;
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl ShufflePushSink for NativeShufflePushSink {
    fn push_block(&mut self, wire_bytes: &[u8]) -> Result<(), Error> {
        let Some(cmd_tx) = self.cmd_tx.as_ref() else {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                "shuffle push stream already closed",
            ));
        };
        if cmd_tx
            .blocking_send(ShufflePushCmd::Block(wire_bytes.to_vec()))
            .is_err()
        {
            self.cmd_tx = None;
            self.task = None;
            if let Some(rx) = self.result_rx.take()
                && let Ok(Err(err)) = rx.blocking_recv()
            {
                return Err(err);
            }
            return Err(Error::new(
                ErrorCode::IoError,
                "shuffle push writer terminated unexpectedly",
            ));
        }
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> Result<(), Error> {
        let Some(cmd_tx) = self.cmd_tx.take() else {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                "shuffle push stream already closed",
            ));
        };
        let _ = cmd_tx.blocking_send(ShufflePushCmd::Finish);
        drop(cmd_tx);
        let result = match self.result_rx.take() {
            Some(rx) => match rx.blocking_recv() {
                Ok(res) => res,
                Err(_) => Err(Error::new(
                    ErrorCode::IoError,
                    "shuffle push writer terminated unexpectedly",
                )),
            },
            None => Err(Error::new(
                ErrorCode::ProtocolError,
                "shuffle push stream already closed",
            )),
        };
        self.task = None;
        result
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_shuffle_push_writer(
    pool: Arc<NodePool>,
    mut conn: NativeNodeConn,
    from_pool: bool,
    endpoint: NodeEndpoint,
    tls_cache: Arc<TlsClientCache>,
    exchange_id: u128,
    input_idx: u16,
    sender_id: String,
    mut cmd_rx: mpsc::Receiver<ShufflePushCmd>,
    result_tx: oneshot::Sender<Result<(), Error>>,
) {
    let label = format!("{} ({})", endpoint.id, endpoint.address);
    let timeout = endpoint_timeout(&endpoint);
    let mut used_once = false;
    while let Some(cmd) = cmd_rx.recv().await {
        match cmd {
            ShufflePushCmd::Block(wire_bytes) => {
                match conn
                    .shuffle_push_async(exchange_id, input_idx, &wire_bytes, timeout, &label)
                    .await
                {
                    Ok(()) => {
                        used_once = true;
                    }
                    Err(_) if from_pool && !used_once && conn.last_write_failed => {
                        // Retry once only if a stale pooled socket failed during write before the
                        // peer could accept and buffer the block (prevents duplicate shuffle rows).
                        let mut fresh =
                            match NativeNodeConn::connect_async(&endpoint, &tls_cache).await {
                                Ok(fresh) => fresh,
                                Err(connect_err) => {
                                    let _ = result_tx.send(Err(connect_err));
                                    return;
                                }
                            };
                        if let Err(retry_err) = fresh
                            .shuffle_push_async(
                                exchange_id,
                                input_idx,
                                &wire_bytes,
                                timeout,
                                &label,
                            )
                            .await
                        {
                            if !fresh.last_transport_broken {
                                pool.checkin(fresh);
                            }
                            let _ = result_tx.send(Err(retry_err));
                            return;
                        }
                        conn = fresh;
                        used_once = true;
                    }
                    Err(err) => {
                        if !conn.last_transport_broken {
                            pool.checkin(conn);
                        }
                        let _ = result_tx.send(Err(err));
                        return;
                    }
                }
            }
            ShufflePushCmd::Finish => {
                let res = match conn
                    .shuffle_eof_async(exchange_id, input_idx, &sender_id, timeout, &label)
                    .await
                {
                    Ok(()) => {
                        pool.checkin(conn);
                        Ok(())
                    }
                    Err(_) if from_pool && !used_once && conn.last_stale_retryable => {
                        match NativeNodeConn::connect_async(&endpoint, &tls_cache).await {
                            Ok(mut fresh) => {
                                match fresh
                                    .shuffle_eof_async(
                                        exchange_id,
                                        input_idx,
                                        &sender_id,
                                        timeout,
                                        &label,
                                    )
                                    .await
                                {
                                    Ok(()) => {
                                        pool.checkin(fresh);
                                        Ok(())
                                    }
                                    Err(retry_err) => {
                                        if !fresh.last_transport_broken {
                                            pool.checkin(fresh);
                                        }
                                        Err(retry_err)
                                    }
                                }
                            }
                            Err(connect_err) => Err(connect_err),
                        }
                    }
                    Err(err) => {
                        if !conn.last_transport_broken {
                            pool.checkin(conn);
                        }
                        Err(err)
                    }
                };
                let _ = result_tx.send(res);
                return;
            }
        }
    }
}

/** Active streaming `INSERT` handle driving one async [`NativeNodeConn`] from a worker thread. */
struct NativeInsertStream {
    runtime: tokio::runtime::Handle,
    pool: Arc<NodePool>,
    conn: Option<NativeNodeConn>,
    timeout: Duration,
    label: String,
    /** Set if any `send_chunk` call failed, preventing returning a desynchronized socket to the pool. */
    broken: bool,
}

impl RemoteInsertStream for NativeInsertStream {
    fn send_chunk(&mut self, data: &[u8]) -> Result<(), Error> {
        let conn = self.conn.as_mut().ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                "remote insert stream already closed",
            )
        })?;
        let res =
            self.runtime
                .block_on(conn.send_insert_data_async(data, self.timeout, &self.label));
        if res.is_err() {
            self.broken = true;
        }
        res
    }

    fn finish(mut self: Box<Self>) -> Result<(), Error> {
        let mut conn = self.conn.take().ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                "remote insert stream already closed",
            )
        })?;
        if self.broken || conn.last_transport_broken {
            return Err(Error::new(
                ErrorCode::IoError,
                format!(
                    "node {} insert stream cannot finish after prior write error",
                    self.label
                ),
            ));
        }
        match self
            .runtime
            .block_on(conn.finish_insert_async(self.timeout, &self.label))
        {
            Ok(()) => {
                self.pool.checkin(conn);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    self.pool.checkin(conn);
                }
                Err(err)
            }
        }
    }
}

/** One persistent async native TCP/TLS session to a remote CoordinatorDB node. */
struct NativeNodeConn {
    stream: AsyncClientStream,
    max_message_size: usize,
    current_db: String,
    /** Set when the last RPC left the socket unusable (I/O error, EOF, or timeout). */
    last_transport_broken: bool,
    /** Set when the last RPC failed with a stale-socket I/O/EOF error (never timeout or STATUS_ERROR). */
    last_stale_retryable: bool,
    /** Set when the last RPC failed during `write_all` before the server could act on it. */
    last_write_failed: bool,
}

/** Open a blocking TCP (and optional TLS) client stream to `endpoint` (used by replication sender). */
pub(crate) fn connect_endpoint_stream(endpoint: &NodeEndpoint) -> Result<ClientStream, Error> {
    let timeout = endpoint_timeout(endpoint);
    let label = format!("{} ({})", endpoint.id, endpoint.address);
    let socket = connect_with_timeout(&endpoint.address, timeout, &label)?;
    let _ = socket.set_nodelay(true);
    let _ = socket.set_read_timeout(Some(timeout));
    let _ = socket.set_write_timeout(Some(timeout));
    tls::connect_address(
        socket,
        &endpoint.address,
        endpoint.tls.enabled,
        endpoint.tls.ca_path.as_deref(),
    )
}

/** Drain every streaming block from an open remote stream into a materialized [`QueryResult`]. */
async fn collect_stream_async(
    pool: Arc<NodePool>,
    mut conn: NativeNodeConn,
    columns: Vec<String>,
    types: Vec<DataType>,
    timeout: Duration,
    label: &str,
) -> Result<QueryResult, Error> {
    let schema = Arc::new(BlockSchema::new(types.clone()));
    let mut rows = Vec::new();
    loop {
        match read_next_stream_block(&mut conn, &schema, &types, timeout, label).await {
            Ok(Some((block, _))) => {
                if block.rows() > 0 {
                    rows.extend(block.to_rows()?);
                }
            }
            Ok(None) => {
                pool.checkin(conn);
                return Ok(QueryResult {
                    columns,
                    types,
                    rows,
                });
            }
            Err((err, reusable)) => {
                if reusable {
                    pool.checkin(conn);
                }
                return Err(err);
            }
        }
    }
}

/**
 * Read and decode the next streaming result frame from `conn`.
 *
 * Returns `Ok(Some(block))` for a data block, `Ok(None)` on `STATUS_STREAM_END`, or
 * `Err((error, reusable))` where `reusable` is `true` only when a clean `STATUS_ERROR` frame
 * left the wire stream synchronized and safe to return to the pool.
 */
async fn read_next_stream_block(
    conn: &mut NativeNodeConn,
    schema: &Arc<BlockSchema>,
    types: &[DataType],
    timeout: Duration,
    label: &str,
) -> Result<Option<(Block, u64)>, (Error, bool)> {
    let frame = conn
        .read_frame_timed(
            conn.max_message_size,
            timeout,
            label,
            "read stream query block",
            "closed the connection mid-stream",
        )
        .await
        .map_err(|err| (err, false))?;
    let frame_bytes = frame.len() as u64;
    let Some((&status, body)) = frame.split_first() else {
        return Err((
            Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent an empty stream frame"),
            ),
            false,
        ));
    };
    match status {
        STATUS_STREAM_BLOCK => {
            let block =
                decode_stream_block(schema, body, &MemoryTracker::unlimited()).map_err(|err| {
                    (
                        Error::new(
                            ErrorCode::ProtocolError,
                            format!(
                                "node {label} sent an invalid columnar stream block: {}",
                                err.message()
                            ),
                        ),
                        false,
                    )
                })?;
            Ok(Some((block, frame_bytes)))
        }
        STATUS_STREAM_BATCH => {
            let rows = decode_stream_batch(body, types).ok_or_else(|| {
                (
                    Error::new(
                        ErrorCode::ProtocolError,
                        format!("node {label} sent an invalid stream batch"),
                    ),
                    false,
                )
            })?;
            let block = Block::from_rows(Arc::clone(schema), rows).map_err(|err| (err, false))?;
            Ok(Some((block, frame_bytes)))
        }
        STATUS_STREAM_END => Ok(None),
        STATUS_ERROR => {
            let reusable = decode_error(body).is_some();
            Err((decode_status_error(body, label), reusable))
        }
        other => Err((
            Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent unexpected stream status {other}"),
            ),
            false,
        )),
    }
}

impl NativeNodeConn {
    async fn connect_async(
        endpoint: &NodeEndpoint,
        tls_cache: &TlsClientCache,
    ) -> Result<Self, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let socket = connect_tcp_async(&endpoint.address, timeout, &label).await?;
        let _ = socket.set_nodelay(true);
        let stream = tokio::time::timeout(
            timeout,
            tls::connect_address_async(
                socket,
                &endpoint.address,
                endpoint.tls.enabled,
                endpoint.tls.ca_path.as_deref(),
                tls_cache,
            ),
        )
        .await
        .map_err(|_| map_timeout_error(&label, "complete TLS handshake"))??;

        let mut conn = Self {
            stream,
            max_message_size: crate::protocol::MAX_FRAME,
            current_db: String::new(),
            last_transport_broken: false,
            last_stale_retryable: false,
            last_write_failed: false,
        };

        let (user, password): (&str, &str) = match &endpoint.auth {
            NodeAuth::Secret(secret) => (NODE_AUTH_USER, secret.as_str()),
            NodeAuth::UserPassword { user, password } => {
                (user.as_str(), password.as_deref().unwrap_or(""))
            }
            NodeAuth::Anonymous => ("default", ""),
        };
        let metadata = ClientMetadata {
            os_user: "",
            client_hostname: "",
            client_agent: "coordinator-node",
            client_revision: 0,
        };
        let mut buf = Vec::with_capacity(128);
        write_hello_with_flags(
            &mut buf,
            HELLO_FLAG_LOCAL_ONLY,
            "coordinator-node",
            VERSION,
            user,
            password,
            "default",
            metadata,
        )
        .map_err(|e| map_io_error(e, &label, "encode HELLO"))?;
        conn.write_all_timed(&buf, timeout, &label, "send HELLO")
            .await?;

        let frame = conn
            .read_frame_timed(
                crate::protocol::MAX_FRAME,
                timeout,
                &label,
                "read HELLO response",
                "closed the connection during HELLO",
            )
            .await?;
        let body = unpack_status(&frame, &label)?;
        let hello = decode_hello(body).ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent an invalid HELLO response"),
            )
        })?;
        if hello.protocol != PROTOCOL_VERSION {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "node {label} speaks protocol version {} (expected {PROTOCOL_VERSION})",
                    hello.protocol
                ),
            ));
        }

        if (hello.max_message_size as usize) < crate::protocol::MIN_FRAME {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "node {label} advertised invalid max_message_size {} (minimum {})",
                    hello.max_message_size,
                    crate::protocol::MIN_FRAME
                ),
            ));
        }
        const MAX_PEER_FRAME_CAP: usize = 256 * 1024 * 1024;
        conn.max_message_size = (hello.max_message_size as usize).min(MAX_PEER_FRAME_CAP);
        conn.current_db = hello.database.to_owned();
        Ok(conn)
    }

    async fn write_all_timed(
        &mut self,
        buf: &[u8],
        timeout: Duration,
        label: &str,
        action: &str,
    ) -> Result<(), Error> {
        self.last_transport_broken = false;
        self.last_stale_retryable = false;
        self.last_write_failed = false;
        let res = tokio::time::timeout(timeout, async {
            self.stream.write_all(buf).await?;
            self.stream.flush().await
        })
        .await;
        match res {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => {
                self.last_transport_broken = true;
                self.last_stale_retryable = true;
                self.last_write_failed = true;
                Err(map_io_error(err, label, action))
            }
            Err(_) => {
                self.last_transport_broken = true;
                Err(map_timeout_error(label, action))
            }
        }
    }

    async fn read_frame_timed(
        &mut self,
        max_message: usize,
        timeout: Duration,
        label: &str,
        action: &str,
        eof_msg: &str,
    ) -> Result<Vec<u8>, Error> {
        let res = tokio::time::timeout(
            timeout,
            read_frame_with_limit_async(&mut self.stream, max_message),
        )
        .await;
        match res {
            Ok(Ok(Some(frame))) => Ok(frame),
            Ok(Ok(None)) => {
                self.last_transport_broken = true;
                self.last_stale_retryable = true;
                Err(Error::new(
                    ErrorCode::IoError,
                    format!("node {label} {eof_msg}"),
                ))
            }
            Ok(Err(err)) => {
                let stale = matches!(
                    err.kind(),
                    io::ErrorKind::ConnectionReset
                        | io::ErrorKind::BrokenPipe
                        | io::ErrorKind::UnexpectedEof
                );
                let mapped = map_io_error(err, label, action);
                self.last_transport_broken = true;
                self.last_stale_retryable = stale && mapped.error_code() == ErrorCode::IoError;
                Err(mapped)
            }
            Err(_) => {
                self.last_transport_broken = true;
                Err(map_timeout_error(label, action))
            }
        }
    }

    /** Unpack a `STATUS_OK` / `STATUS_ERROR` frame, marking the socket unusable on framing/status corruption. */
    fn unpack_status<'a>(&mut self, frame: &'a [u8], label: &str) -> Result<&'a [u8], Error> {
        let Some((&status, body)) = frame.split_first() else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent an empty response frame"),
            ));
        };
        match status {
            STATUS_OK => Ok(body),
            STATUS_ERROR => {
                let err = decode_status_error(body, label);
                if err.error_code() == ErrorCode::ProtocolError && decode_error(body).is_none() {
                    self.last_transport_broken = true;
                }
                Err(err)
            }
            other => {
                self.last_transport_broken = true;
                Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {label} sent unknown response status {other}"),
                ))
            }
        }
    }

    /** Mark the connection unusable if a peer response failed protocol decoding (not a clean `STATUS_ERROR`). */
    fn guard_wire_decode<T>(&mut self, frame: &[u8], res: Result<T, Error>) -> Result<T, Error> {
        if res.is_err() && frame.first().copied() != Some(STATUS_ERROR) {
            self.last_transport_broken = true;
        }
        res
    }

    async fn probe_status_async(
        &mut self,
        endpoint: &NodeEndpoint,
    ) -> Result<NodeStatusInfo, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(8);
        write_node_status(&mut buf).map_err(|e| map_io_error(e, &label, "encode node status"))?;
        self.write_all_timed(&buf, timeout, &label, "send node status probe")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read node status probe",
                "closed the connection during status probe",
            )
            .await?;
        let body = self.unpack_status(&frame, &label)?;
        let Some(payload) = decode_node_status(body) else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent an invalid node status response"),
            ));
        };
        let mut epoch = 0u64;
        let mut applied_lsn = 0u64;
        let mut lag_ms = 0u64;
        let mut replication_state = String::new();
        for (k, v) in &payload.extra {
            match k.as_str() {
                "shard_epoch" => {
                    if let Ok(parsed) = v.parse::<u64>() {
                        epoch = parsed;
                    }
                }
                "applied_lsn" => {
                    if let Ok(parsed) = v.parse::<u64>() {
                        applied_lsn = parsed;
                    }
                }
                "lag_ms" => {
                    if let Ok(parsed) = v.parse::<u64>() {
                        lag_ms = parsed;
                    }
                }
                "replication_state" => replication_state = v.clone(),
                _ => {}
            }
        }
        Ok(NodeStatusInfo {
            free_bytes: payload.free_bytes,
            total_bytes: payload.total_bytes,
            readonly: payload.readonly,
            node_id: payload.node_id,
            server_version: payload.server_version,
            epoch,
            applied_lsn,
            lag_ms,
            replication_state,
        })
    }

    /** Decode a `STATUS_ERROR` frame body, marking the socket broken if the payload is malformed. */
    fn unpack_stream_error(&mut self, body: &[u8], label: &str) -> Error {
        if decode_error(body).is_none() {
            self.last_transport_broken = true;
        }
        decode_status_error(body, label)
    }

    async fn ensure_database_async(
        &mut self,
        db: &str,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        // Database names are case-sensitive in the catalog; never treat `"app"` and `"App"` as equal.
        if self.current_db == db {
            return Ok(());
        }
        let sql = format!("USE {}", quote_identifier(db));
        self.query_async(&sql, &[], None, endpoint).await?;
        self.current_db = db.to_owned();
        Ok(())
    }

    async fn query_async(
        &mut self,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
        endpoint: &NodeEndpoint,
    ) -> Result<QueryResult, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(sql.len() + 48);
        if identity.is_some() {
            write_shard_query_with_limit(&mut buf, sql, settings, identity, self.max_message_size)
        } else if settings.is_empty() {
            write_query_with_limit(&mut buf, sql, self.max_message_size)
        } else {
            write_query_settings_with_limit(&mut buf, sql, settings, self.max_message_size)
        }
        .map_err(|e| map_io_error(e, &label, "encode query"))?;
        self.write_all_timed(&buf, timeout, &label, "send query")
            .await?;

        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read query response",
                "closed the connection during query",
            )
            .await?;
        let body = self.unpack_status(&frame, &label)?;
        let Some(decoded) = decode_result(body) else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent an invalid query result"),
            ));
        };
        let columns: Vec<String> = decoded.columns.iter().map(|s| (*s).to_owned()).collect();
        let types = decoded.types.clone();
        let mut rows = Vec::with_capacity(decoded.row_count);
        let mut cursor = decoded.rows();
        let mut row = Vec::new();
        while cursor.next_into(&mut row) {
            rows.push(std::mem::take(&mut row));
        }
        Ok(QueryResult {
            columns,
            types,
            rows,
        })
    }

    async fn begin_query_stream_async(
        &mut self,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
        endpoint: &NodeEndpoint,
    ) -> Result<(Vec<String>, Vec<DataType>), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(sql.len() + 48);
        if identity.is_some() {
            write_shard_query_stream_with_limit(
                &mut buf,
                sql,
                settings,
                identity,
                self.max_message_size,
            )
        } else if settings.is_empty() {
            write_query_stream_with_limit(&mut buf, sql, self.max_message_size)
        } else {
            write_query_stream_settings_with_limit(&mut buf, sql, settings, self.max_message_size)
        }
        .map_err(|e| map_io_error(e, &label, "encode stream query"))?;
        self.write_all_timed(&buf, timeout, &label, "send stream query")
            .await?;

        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read stream header",
                "closed the connection during stream header",
            )
            .await?;
        let Some((&status, body)) = frame.split_first() else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent an empty stream header"),
            ));
        };
        match status {
            STATUS_STREAM_HEADER => match decode_stream_header(body) {
                Some(header) => Ok(header),
                None => {
                    self.last_transport_broken = true;
                    Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!("node {label} sent an invalid stream header"),
                    ))
                }
            },
            STATUS_ERROR => Err(self.unpack_stream_error(body, &label)),
            other => {
                self.last_transport_broken = true;
                Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {label} sent unexpected stream header status {other}"),
                ))
            }
        }
    }

    async fn begin_insert_async(
        &mut self,
        prefix: &str,
        format: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(prefix.len() + format.len() + 64);
        if identity.is_some() {
            write_shard_insert_with_limit(
                &mut buf,
                prefix,
                format,
                settings,
                identity,
                self.max_message_size,
            )
            .map_err(|e| map_io_error(e, &label, "encode shard streaming INSERT"))?;
        } else {
            write_insert_with_limit(&mut buf, prefix, format, settings, self.max_message_size)
                .map_err(|e| map_io_error(e, &label, "encode streaming INSERT"))?;
        }
        self.write_all_timed(&buf, timeout, &label, "begin streaming INSERT")
            .await
    }

    async fn send_insert_data_async(
        &mut self,
        data: &[u8],
        timeout: Duration,
        label: &str,
    ) -> Result<(), Error> {
        if data.is_empty() {
            return Ok(());
        }
        let max_chunk = self.max_message_size.saturating_sub(1).max(1);
        let mut buf = Vec::new();
        for chunk in data.chunks(max_chunk) {
            buf.clear();
            write_insert_data(&mut buf, chunk, self.max_message_size)
                .map_err(|e| map_io_error(e, label, "encode INSERT data"))?;
            self.write_all_timed(&buf, timeout, label, "send INSERT data")
                .await?;
        }
        Ok(())
    }

    async fn finish_insert_async(&mut self, timeout: Duration, label: &str) -> Result<(), Error> {
        let mut buf = Vec::with_capacity(8);
        write_insert_end(&mut buf, self.max_message_size)
            .map_err(|e| map_io_error(e, label, "encode INSERT end"))?;
        self.write_all_timed(&buf, timeout, label, "finish INSERT")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                label,
                "read INSERT response",
                "closed the connection during INSERT",
            )
            .await?;
        let _ = self.unpack_status(&frame, label)?;
        Ok(())
    }

    async fn table_stats_async(
        &mut self,
        db: &str,
        table: &str,
        endpoint: &NodeEndpoint,
    ) -> Result<Option<TableStatsSnapshot>, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(db.len() + table.len() + 16);
        write_table_stats_with_limit(&mut buf, db, table, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode table stats request"))?;
        self.write_all_timed(&buf, timeout, &label, "send table stats request")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read table stats response",
                "closed connection during table stats",
            )
            .await?;
        let body = self.unpack_status(&frame, &label)?;
        let Some(stats) = decode_table_stats(body) else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent invalid table stats payload"),
            ));
        };
        Ok(stats)
    }

    async fn shuffle_prepare_async(
        &mut self,
        req: &ShufflePrepareRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(128);
        write_shuffle_prepare_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode shuffle prepare"))?;
        self.write_all_timed(&buf, timeout, &label, "send shuffle prepare")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read shuffle prepare response",
                "closed connection during shuffle prepare",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }

    async fn dag_stage_scatter_async(
        &mut self,
        req: &DagStageScatterRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(256 + req.sql.len());
        write_dag_stage_scatter_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode DAG stage scatter"))?;
        self.write_all_timed(&buf, timeout, &label, "send DAG stage scatter")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read DAG stage scatter response",
                "closed connection during DAG stage scatter",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }

    async fn shuffle_push_async(
        &mut self,
        exchange_id: u128,
        input_idx: u16,
        wire_bytes: &[u8],
        timeout: Duration,
        label: &str,
    ) -> Result<(), Error> {
        let mut buf = Vec::with_capacity(32 + wire_bytes.len());
        write_shuffle_push_with_limit(
            &mut buf,
            exchange_id,
            input_idx,
            wire_bytes,
            self.max_message_size,
        )
        .map_err(|e| map_io_error(e, label, "encode shuffle push block"))?;
        self.write_all_timed(&buf, timeout, label, "send shuffle push block")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                label,
                "read shuffle push ack",
                "closed connection during shuffle push",
            )
            .await?;
        let _ = self.unpack_status(&frame, label)?;
        Ok(())
    }

    async fn shuffle_eof_async(
        &mut self,
        exchange_id: u128,
        input_idx: u16,
        sender_id: &str,
        timeout: Duration,
        label: &str,
    ) -> Result<(), Error> {
        let mut buf = Vec::with_capacity(32 + sender_id.len());
        write_shuffle_eof_with_limit(
            &mut buf,
            exchange_id,
            input_idx,
            sender_id,
            self.max_message_size,
        )
        .map_err(|e| map_io_error(e, label, "encode shuffle EOF"))?;
        self.write_all_timed(&buf, timeout, label, "send shuffle EOF")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                label,
                "read shuffle EOF ack",
                "closed connection during shuffle EOF",
            )
            .await?;
        let _ = self.unpack_status(&frame, label)?;
        Ok(())
    }

    async fn begin_dag_stage_async(
        &mut self,
        req: &DagStageStreamRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<(Vec<String>, Vec<DataType>), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(256 + req.sql.len());
        write_dag_stage_stream_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode DAG stage stream"))?;
        self.write_all_timed(&buf, timeout, &label, "send DAG stage stream")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read DAG stage stream header",
                "closed connection during DAG stage stream header",
            )
            .await?;
        let Some((&status, body)) = frame.split_first() else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent empty DAG stage stream header"),
            ));
        };
        match status {
            STATUS_STREAM_HEADER => match decode_stream_header(body) {
                Some(header) => Ok(header),
                None => {
                    self.last_transport_broken = true;
                    Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!("node {label} sent invalid DAG stage stream header"),
                    ))
                }
            },
            STATUS_ERROR => Err(self.unpack_stream_error(body, &label)),
            other => {
                self.last_transport_broken = true;
                Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {label} sent unexpected DAG stage stream status {other}"),
                ))
            }
        }
    }

    async fn shuffle_abort_async(
        &mut self,
        exchange_id: u128,
        reason: &str,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(32 + reason.len());
        write_shuffle_abort_with_limit(&mut buf, exchange_id, reason, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode shuffle abort"))?;
        self.write_all_timed(&buf, timeout, &label, "send shuffle abort")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read shuffle abort ack",
                "closed connection during shuffle abort",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }

    async fn tx_begin_async(
        &mut self,
        gtx_id: u128,
        read_only: bool,
        current_db: &str,
        idle_timeout_ms: u64,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(64 + current_db.len());
        write_tx_begin_with_limit(
            &mut buf,
            gtx_id,
            read_only,
            current_db,
            idle_timeout_ms,
            self.max_message_size,
        )
        .map_err(|e| map_io_error(e, &label, "encode tx begin"))?;
        self.write_all_timed(&buf, timeout, &label, "send tx begin")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read tx begin ack",
                "closed connection during tx begin",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }

    async fn tx_query_async(
        &mut self,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
        endpoint: &NodeEndpoint,
    ) -> Result<QueryResult, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(64 + current_db.len() + sql.len());
        write_tx_query_with_limit(
            &mut buf,
            gtx_id,
            current_db,
            sql,
            settings,
            identity,
            self.max_message_size,
        )
        .map_err(|e| map_io_error(e, &label, "encode tx query"))?;
        self.write_all_timed(&buf, timeout, &label, "send tx query")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read tx query response",
                "closed connection during tx query",
            )
            .await?;
        let body = self.unpack_status(&frame, &label)?;
        let Some(decoded) = decode_result(body) else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent invalid tx query result"),
            ));
        };
        let columns: Vec<String> = decoded.columns.iter().map(|s| (*s).to_owned()).collect();
        let types = decoded.types.clone();
        let mut rows = Vec::with_capacity(decoded.row_count);
        let mut cursor = decoded.rows();
        let mut row = Vec::new();
        while cursor.next_into(&mut row) {
            rows.push(std::mem::take(&mut row));
        }
        Ok(QueryResult {
            columns,
            types,
            rows,
        })
    }

    async fn begin_tx_query_stream_async(
        &mut self,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
        endpoint: &NodeEndpoint,
    ) -> Result<(Vec<String>, Vec<DataType>), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(64 + current_db.len() + sql.len());
        write_tx_query_stream_with_limit(
            &mut buf,
            gtx_id,
            current_db,
            sql,
            settings,
            identity,
            self.max_message_size,
        )
        .map_err(|e| map_io_error(e, &label, "encode tx query stream"))?;
        self.write_all_timed(&buf, timeout, &label, "send tx query stream")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read tx query stream header",
                "closed connection during tx query stream",
            )
            .await?;
        let Some((&status, body)) = frame.split_first() else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent empty tx query stream header"),
            ));
        };
        match status {
            STATUS_STREAM_HEADER => match decode_stream_header(body) {
                Some(header) => Ok(header),
                None => {
                    self.last_transport_broken = true;
                    Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!("node {label} sent invalid tx query stream header"),
                    ))
                }
            },
            STATUS_ERROR => Err(self.unpack_stream_error(body, &label)),
            other => {
                self.last_transport_broken = true;
                Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {label} sent unexpected tx query stream status {other}"),
                ))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn begin_tx_insert_async(
        &mut self,
        gtx_id: u128,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(96 + current_db.len() + prefix.len() + format.len());
        write_tx_insert_with_limit(
            &mut buf,
            gtx_id,
            current_db,
            prefix,
            format,
            settings,
            identity,
            self.max_message_size,
        )
        .map_err(|e| map_io_error(e, &label, "encode tx insert"))?;
        self.write_all_timed(&buf, timeout, &label, "begin tx insert")
            .await
    }

    async fn tx_savepoint_async(
        &mut self,
        gtx_id: u128,
        op: TxSavepointOp,
        name: &str,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(32 + name.len());
        write_tx_savepoint_with_limit(&mut buf, gtx_id, op, name, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode tx savepoint"))?;
        self.write_all_timed(&buf, timeout, &label, "send tx savepoint")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read tx savepoint ack",
                "closed connection during tx savepoint",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }

    async fn tx_prepare_async(
        &mut self,
        gtx_id: u128,
        timeout_ms: u64,
        endpoint: &NodeEndpoint,
    ) -> Result<bool, Error> {
        let timeout = endpoint_timeout(endpoint).max(Duration::from_millis(timeout_ms + 2_000));
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(32);
        write_tx_prepare_with_limit(&mut buf, gtx_id, timeout_ms, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode tx prepare"))?;
        self.write_all_timed(&buf, timeout, &label, "send tx prepare")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read tx prepare response",
                "closed connection during tx prepare",
            )
            .await?;
        let res = decode_tx_prepare_response(&frame);
        self.guard_wire_decode(&frame, res)
    }

    async fn tx_commit_async(
        &mut self,
        gtx_id: u128,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(24);
        write_tx_commit_with_limit(&mut buf, gtx_id, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode tx commit"))?;
        self.write_all_timed(&buf, timeout, &label, "send tx commit")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read tx commit ack",
                "closed connection during tx commit",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }

    async fn tx_abort_async(&mut self, gtx_id: u128, endpoint: &NodeEndpoint) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(24);
        write_tx_abort_with_limit(&mut buf, gtx_id, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode tx abort"))?;
        self.write_all_timed(&buf, timeout, &label, "send tx abort")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read tx abort ack",
                "closed connection during tx abort",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }

    async fn backup_shard_async(
        &mut self,
        req: &ShardBackupRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<ShardBackupResult, Error> {
        let write_timeout = endpoint_timeout(endpoint);
        // Backups may transfer large data volumes; allow long server-side execution while
        // still respecting peer disconnects and explicit KILL BACKUP cancellation.
        let read_timeout = write_timeout.max(Duration::from_secs(3_600));
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(256 + req.canonical_sql.len());
        write_backup_shard_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode backup shard"))?;
        self.write_all_timed(&buf, write_timeout, &label, "send backup shard")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                read_timeout,
                &label,
                "read backup shard response",
                "closed connection during shard backup",
            )
            .await?;
        let res = decode_backup_shard_response(&frame);
        self.guard_wire_decode(&frame, res)
    }

    async fn restore_shard_async(
        &mut self,
        req: &ShardRestoreRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<ShardRestoreResult, Error> {
        let write_timeout = endpoint_timeout(endpoint);
        let read_timeout = write_timeout.max(Duration::from_secs(3_600));
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(256 + req.canonical_sql.len());
        write_restore_shard_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode restore shard"))?;
        self.write_all_timed(&buf, write_timeout, &label, "send restore shard")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                read_timeout,
                &label,
                "read restore shard response",
                "closed connection during shard restore",
            )
            .await?;
        let res = decode_restore_shard_response(&frame);
        self.guard_wire_decode(&frame, res)
    }

    async fn kill_backup_async(
        &mut self,
        backup_id: &str,
        endpoint: &NodeEndpoint,
    ) -> Result<bool, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(8 + backup_id.len());
        write_kill_backup_with_limit(&mut buf, backup_id, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode kill backup"))?;
        self.write_all_timed(&buf, timeout, &label, "send kill backup")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read kill backup response",
                "closed connection during kill backup",
            )
            .await?;
        let res = decode_kill_backup_response(&frame);
        self.guard_wire_decode(&frame, res)
    }

    async fn search_term_stats_async(
        &mut self,
        req: &SearchTermStatsRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<SearchTermStatsResponse, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(128);
        write_search_term_stats_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode search term stats"))?;
        self.write_all_timed(&buf, timeout, &label, "send search term stats")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read search term stats response",
                "closed connection during search term stats",
            )
            .await?;
        let res = decode_search_term_stats_response(&frame);
        self.guard_wire_decode(&frame, res)
    }

    async fn search_scatter_async(
        &mut self,
        req: &SearchScatterRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<SearchScatterResponse, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(256);
        write_search_scatter_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode search scatter"))?;
        self.write_all_timed(&buf, timeout, &label, "send search scatter")
            .await?;

        let open_frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read search scatter open frame",
                "closed connection during search scatter",
            )
            .await?;
        let mut wire_bytes = 4u64.saturating_add(open_frame.len() as u64);
        let open_res = decode_search_scatter_open(&open_frame);
        let (snapshot_token, branch_count) = self.guard_wire_decode(&open_frame, open_res)?;

        let mut branches = Vec::with_capacity(usize::from(branch_count));
        for _ in 0..branch_count {
            let hdr_frame = match self
                .read_frame_timed(
                    self.max_message_size,
                    timeout,
                    &label,
                    "read search scatter branch header",
                    "closed connection during search scatter branch header",
                )
                .await
            {
                Ok(frame) => frame,
                Err(err) => {
                    // Opening frame already arrived from the peer, so this is not an idle stale socket.
                    self.last_stale_retryable = false;
                    return Err(err);
                }
            };
            wire_bytes = wire_bytes.saturating_add(4u64.saturating_add(hdr_frame.len() as u64));
            let Some((&status, body)) = hdr_frame.split_first() else {
                self.last_transport_broken = true;
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {label} sent empty search scatter branch header"),
                ));
            };
            let (branch_id, has_row_locator, columns, types) = match status {
                STATUS_STREAM_HEADER => match decode_search_scatter_branch_header(body) {
                    Some(parsed) => parsed,
                    None => {
                        self.last_transport_broken = true;
                        return Err(Error::new(
                            ErrorCode::ProtocolError,
                            format!("node {label} sent invalid search scatter branch header"),
                        ));
                    }
                },
                STATUS_ERROR => {
                    self.last_transport_broken = true;
                    return Err(decode_status_error(body, &label));
                }
                other => {
                    self.last_transport_broken = true;
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!(
                            "node {label} sent unexpected search scatter header status {other}"
                        ),
                    ));
                }
            };

            let schema = Arc::new(BlockSchema::new(types.clone()));
            let mut blocks = Vec::new();
            loop {
                let frame = match self
                    .read_frame_timed(
                        self.max_message_size,
                        timeout,
                        &label,
                        "read search scatter branch block",
                        "closed connection during search scatter branch stream",
                    )
                    .await
                {
                    Ok(frame) => frame,
                    Err(err) => {
                        self.last_stale_retryable = false;
                        return Err(err);
                    }
                };
                wire_bytes = wire_bytes.saturating_add(4u64.saturating_add(frame.len() as u64));
                let Some((&status, body)) = frame.split_first() else {
                    self.last_transport_broken = true;
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!("node {label} sent empty search scatter stream frame"),
                    ));
                };
                match status {
                    STATUS_STREAM_BLOCK => {
                        let block = decode_stream_block(&schema, body, &MemoryTracker::unlimited())
                            .inspect_err(|_| {
                                self.last_transport_broken = true;
                            })?;
                        if block.rows() > 0 {
                            blocks.push(block);
                        }
                    }
                    STATUS_STREAM_END => break,
                    STATUS_ERROR => {
                        self.last_transport_broken = true;
                        return Err(decode_status_error(body, &label));
                    }
                    other => {
                        self.last_transport_broken = true;
                        return Err(Error::new(
                            ErrorCode::ProtocolError,
                            format!(
                                "node {label} sent unexpected search scatter block status {other}"
                            ),
                        ));
                    }
                }
            }
            branches.push(SearchScatterBranchResult {
                branch_id,
                columns,
                types,
                has_row_locator,
                blocks,
            });
        }

        Ok(SearchScatterResponse {
            snapshot_token,
            branches,
            wire_bytes,
        })
    }

    async fn fetch_by_locator_async(
        &mut self,
        req: &FetchByLocatorRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<FetchByLocatorResponse, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(32 + req.columns.len() * 4 + req.locators.len() * 16);
        write_fetch_by_locator_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode fetch by locator"))?;
        self.write_all_timed(&buf, timeout, &label, "send fetch by locator")
            .await?;

        let hdr_frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read fetch by locator header",
                "closed connection during fetch by locator",
            )
            .await?;
        let mut wire_bytes = 4u64.saturating_add(hdr_frame.len() as u64);
        let Some((&status, body)) = hdr_frame.split_first() else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent empty fetch by locator header"),
            ));
        };
        let types = match status {
            STATUS_STREAM_HEADER => match decode_stream_header(body) {
                Some((_, types)) => types,
                None => {
                    self.last_transport_broken = true;
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!("node {label} sent invalid fetch by locator header"),
                    ));
                }
            },
            // Clean single-frame error (e.g. SEARCH_SNAPSHOT_EXPIRED 5014): connection stays healthy.
            STATUS_ERROR => return Err(self.unpack_stream_error(body, &label)),
            other => {
                self.last_transport_broken = true;
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {label} sent unexpected fetch by locator status {other}"),
                ));
            }
        };

        let schema = Arc::new(BlockSchema::new(types));
        let mut blocks = Vec::new();
        loop {
            let frame = match self
                .read_frame_timed(
                    self.max_message_size,
                    timeout,
                    &label,
                    "read fetch by locator block",
                    "closed connection during fetch by locator stream",
                )
                .await
            {
                Ok(frame) => frame,
                Err(err) => {
                    // Header frame already arrived from the peer, so this is not an idle stale socket.
                    self.last_stale_retryable = false;
                    return Err(err);
                }
            };
            wire_bytes = wire_bytes.saturating_add(4u64.saturating_add(frame.len() as u64));
            let Some((&status, body)) = frame.split_first() else {
                self.last_transport_broken = true;
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {label} sent empty fetch by locator stream frame"),
                ));
            };
            match status {
                STATUS_STREAM_BLOCK => {
                    let block = decode_stream_block(&schema, body, &MemoryTracker::unlimited())
                        .inspect_err(|_| {
                            self.last_transport_broken = true;
                        })?;
                    if block.rows() > 0 {
                        blocks.push(block);
                    }
                }
                STATUS_STREAM_END => break,
                STATUS_ERROR => {
                    self.last_transport_broken = true;
                    return Err(decode_status_error(body, &label));
                }
                other => {
                    self.last_transport_broken = true;
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!(
                            "node {label} sent unexpected fetch by locator block status {other}"
                        ),
                    ));
                }
            }
        }

        Ok(FetchByLocatorResponse { blocks, wire_bytes })
    }

    async fn release_search_snapshot_async(
        &mut self,
        snapshot_token: u64,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(16);
        write_search_release_snapshot_with_limit(&mut buf, snapshot_token, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode search release snapshot"))?;
        self.write_all_timed(&buf, timeout, &label, "send search release snapshot")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read search release snapshot ack",
                "closed connection during search release snapshot",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }
}

fn endpoint_timeout(endpoint: &NodeEndpoint) -> Duration {
    Duration::from_millis(endpoint.timeout_ms)
}

async fn connect_tcp_async(
    address: &str,
    timeout: Duration,
    label: &str,
) -> Result<tokio::net::TcpStream, Error> {
    let deadline = tokio::time::Instant::now() + timeout;
    let remaining = || deadline.saturating_duration_since(tokio::time::Instant::now());
    let addrs: Vec<_> = tokio::time::timeout(remaining(), tokio::net::lookup_host(address))
        .await
        .map_err(|_| map_timeout_error(label, "resolve address"))?
        .map_err(|e| map_io_error(e, label, "resolve address"))?
        .collect();
    if addrs.is_empty() {
        return Err(Error::new(
            ErrorCode::IoError,
            format!("node {label} address did not resolve"),
        ));
    }
    let mut last_err: Option<Error> = None;
    for addr in addrs {
        let rem = remaining();
        if rem.is_zero() {
            return Err(map_timeout_error(label, "connect"));
        }
        match tokio::time::timeout(rem, tokio::net::TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(err)) => last_err = Some(map_io_error(err, label, "connect")),
            Err(_) => return Err(map_timeout_error(label, "connect")),
        }
    }
    Err(last_err
        .unwrap_or_else(|| map_io_error(io::Error::other("connection failed"), label, "connect")))
}

fn connect_with_timeout(address: &str, timeout: Duration, label: &str) -> Result<TcpStream, Error> {
    let addrs: Vec<_> = address
        .to_socket_addrs()
        .map_err(|e| map_io_error(e, label, "resolve address"))?
        .collect();
    if addrs.is_empty() {
        return Err(Error::new(
            ErrorCode::IoError,
            format!("node {label} address did not resolve"),
        ));
    }
    let mut last_err = None;
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, timeout) {
            Ok(stream) => return Ok(stream),
            Err(err) => last_err = Some(err),
        }
    }
    Err(map_io_error(
        last_err.unwrap_or_else(|| io::Error::other("connection failed")),
        label,
        "connect",
    ))
}

fn map_io_error(err: io::Error, label: &str, action: &str) -> Error {
    // Preserve wrapped protocol/frame errors (`RequestTooLarge`, `ProtocolError`, etc.)
    // instead of collapsing them into `IoError`.
    if err.get_ref().is_some_and(|inner| inner.is::<Error>()) {
        return Error::from(err).with_context(format!("node {label} failed to {action}"));
    }
    let code = match err.kind() {
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => ErrorCode::TimeoutExceeded,
        _ => ErrorCode::IoError,
    };
    Error::new(code, format!("node {label} failed to {action}: {err}"))
}

fn map_timeout_error(label: &str, action: &str) -> Error {
    Error::new(
        ErrorCode::TimeoutExceeded,
        format!("node {label} timed out while trying to {action}"),
    )
}

fn unpack_status<'a>(frame: &'a [u8], label: &str) -> Result<&'a [u8], Error> {
    let Some((&status, body)) = frame.split_first() else {
        return Err(Error::new(
            ErrorCode::ProtocolError,
            format!("node {label} sent an empty response frame"),
        ));
    };
    match status {
        STATUS_OK => Ok(body),
        STATUS_ERROR => Err(decode_status_error(body, label)),
        other => Err(Error::new(
            ErrorCode::ProtocolError,
            format!("node {label} sent unknown response status {other}"),
        )),
    }
}

fn decode_status_error(body: &[u8], label: &str) -> Error {
    if let Some((code_num, text)) = decode_error(body) {
        let code = ErrorCode::from_number(code_num).unwrap_or(ErrorCode::InternalError);
        let message = strip_exception_prefix(text).to_owned();
        Error::new(code, message)
    } else {
        Error::new(
            ErrorCode::ProtocolError,
            format!("node {label} sent a malformed error response"),
        )
    }
}

fn strip_exception_prefix(text: &str) -> &str {
    if let Some(rest) = text.strip_prefix("CoordinatorDB::Exception [")
        && let Some((_, message)) = rest.split_once("]: ")
    {
        return message;
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{
        Request, decode_request, error_response_with_limit, result_response_with_limit,
        write_frame_with_limit_async,
    };

    async fn loopback_conn_pair(current_db: &str) -> (NativeNodeConn, tokio::net::TcpStream) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (client_res, server_res) =
            tokio::join!(tokio::net::TcpStream::connect(addr), listener.accept());
        let client = client_res.unwrap();
        let (server, _) = server_res.unwrap();
        let conn = NativeNodeConn {
            stream: AsyncClientStream::Plain(client),
            max_message_size: crate::protocol::MAX_FRAME,
            current_db: current_db.to_owned(),
            last_transport_broken: false,
            last_stale_retryable: false,
            last_write_failed: false,
        };
        (conn, server)
    }

    #[test]
    fn node_pool_clear_database_matches_exact_case() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let pool = NodePool::new();
            let (conn_lower, _srv_lower) = loopback_conn_pair("app").await;
            let (conn_upper, _srv_upper) = loopback_conn_pair("App").await;
            pool.checkin(conn_lower);
            pool.checkin(conn_upper);

            pool.clear_database("app");

            let remaining = pool.checkout().expect("case-distinct DB must stay pooled");
            assert_eq!(remaining.current_db, "App");
            assert!(pool.checkout().is_none());
        });
    }

    #[test]
    fn ensure_database_switches_for_case_distinct_names() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (mut conn, mut server) = loopback_conn_pair("app").await;
            let endpoint = NodeEndpoint {
                id: "shard-1".to_owned(),
                address: "127.0.0.1:1".to_owned(),
                auth: NodeAuth::Anonymous,
                timeout_ms: 2_000,
                weight: 100,
                max_disk_usage_percent: 90,
                tls: Default::default(),
            };
            let peer = tokio::spawn(async move {
                let frame = read_frame_with_limit_async(&mut server, crate::protocol::MAX_FRAME)
                    .await
                    .unwrap()
                    .expect("expected USE frame");
                let req = decode_request(&frame).unwrap();
                let Request::Query(sql) = req else {
                    panic!("expected USE query, got {req:?}");
                };
                assert_eq!(sql, "USE App");
                let ok = result_response_with_limit(
                    &QueryResult {
                        columns: Vec::new(),
                        types: Vec::new(),
                        rows: Vec::new(),
                    },
                    crate::protocol::MAX_FRAME,
                )
                .unwrap();
                write_frame_with_limit_async(&mut server, &ok, crate::protocol::MAX_FRAME)
                    .await
                    .unwrap();
            });

            conn.ensure_database_async("App", &endpoint).await.unwrap();
            assert_eq!(conn.current_db, "App");
            peer.await.unwrap();
        });
    }

    #[test]
    fn malformed_stream_error_marks_connection_non_reusable() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let schema = Arc::new(BlockSchema::new(vec![DataType::UInt64]));
            let types = vec![DataType::UInt64];

            // Well-formed STATUS_ERROR keeps the connection reusable.
            let (mut conn_ok, mut server_ok) = loopback_conn_pair("default").await;
            let valid_err = error_response_with_limit(
                &Error::new(ErrorCode::UnknownTable, "Unknown table t"),
                crate::protocol::MAX_FRAME,
            );
            write_frame_with_limit_async(&mut server_ok, &valid_err, crate::protocol::MAX_FRAME)
                .await
                .unwrap();
            let (err, reusable) = read_next_stream_block(
                &mut conn_ok,
                &schema,
                &types,
                Duration::from_secs(2),
                "peer",
            )
            .await
            .unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::UnknownTable);
            assert!(reusable);

            // Truncated STATUS_ERROR must not return the socket to the pool.
            let (mut conn_bad, mut server_bad) = loopback_conn_pair("default").await;
            write_frame_with_limit_async(
                &mut server_bad,
                &[STATUS_ERROR, 0x01],
                crate::protocol::MAX_FRAME,
            )
            .await
            .unwrap();
            let (err, reusable) = read_next_stream_block(
                &mut conn_bad,
                &schema,
                &types,
                Duration::from_secs(2),
                "peer",
            )
            .await
            .unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ProtocolError);
            assert!(!reusable);
        });
    }
}
