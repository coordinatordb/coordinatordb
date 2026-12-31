/*!
 * Local execution, disk-space probe, backup/restore, and streaming-insert adapters
 * bridging a local [`coordinator::Connection`] / [`ServerContext`] into
 * [`coordinator_cluster`].
 */

use crate::server::{InsertDecoder, append_insert_rows, flush_insert_rows};
use coordinator::{
    BackupJobRegistration, BackupOperation, Bm25GlobalStats, Bm25TermStats, ClusterBackupHandle,
    ClusterStats, Connection, DagPlanConfig, DataType, DistributedDag, DistributedTableProvider,
    Error, ErrorCode, ExchangeSource, QueryParams, QueryResult, QueryStream, RowLocator,
    SearchScatterBranchInput, ServerContext, ShardBackupOptions, ShardBackupReport,
    ShardRestoreOptions, ShardRestoreReport, TableDef, TableStatsSnapshot,
};
use coordinator_cluster::{
    ClusterBackupJobSpec, ClusterBackupMonitor, LocalBlockStream, LocalDiskProbe, LocalExecutor,
    RemoteInsertStream, SearchScatterBranch, SearchScatterBranchResult, SearchScatterResponse,
    ShardBackupRequest, ShardBackupResult, ShardRestoreRequest, ShardRestoreResult,
    ShardSequenceState,
};
use coordinator_columns::Block;
use coordinator_files::DiskSpace;
use coordinator_sql::{Setting, quote_identifier};
use std::sync::Arc;
use std::time::Duration;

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
