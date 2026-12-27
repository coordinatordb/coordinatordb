/*!
 * The system table operator ([`PlanNode::SystemTableScan`]): the rows of a table of the
 * `system` database (`system.table_catalog`, ...), and [`StorageSystem`], the
 * [`SystemContext`] the tables (and the engine's `SHOW CREATE`) read the connection
 * through.
 *
 * Like the other leaves this emits `outer ++ local`, the local row being the table's
 * columns. The scan opens on the first pull, when the values of its key terms can be
 * evaluated (they may be parameters or runtime values); it then lists the objects those
 * names allow and computes their rows one object at a time, so it holds one table's
 * rows (its columns, its parts) at a time.
 *
 * The context reads the statement's own catalog and storage, so the rows describe the
 * snapshot the rest of the statement reads: a table's totals and parts come from its
 * engine through the same session as a scan of the table would.
 *
 * [`PlanNode::SystemTableScan`]: coordinator_plan::PlanNode::SystemTableScan
 */

use coordinator_catalog::{Catalog, SequenceStateStore, TableDef, ViewDef};
use coordinator_expr::eval;
use coordinator_plan::SystemTableScan;
use coordinator_storage::{StorageView, TtlPartInfo, TtlRangeInfo};
use coordinator_system::{
    AccessSource, AsyncInsertSource, BackupSource, ConnectionSource, DistributedTransactionSource,
    MetastoreSource, MvRefreshSource, NodeSource, PartSizes, ProcessList, ReplicationSource,
    Setting, StorageConnectionSource, SystemAsyncInsert, SystemBackup, SystemConnection,
    SystemContext, SystemDisk, SystemDistributedTransaction, SystemFilter, SystemGrant,
    SystemMetastore, SystemMutation, SystemMvRefresh, SystemNode, SystemPart, SystemProcedure,
    SystemProcess, SystemQuota, SystemQuotaUsage, SystemReplicationStatus, SystemRole,
    SystemRoleGrant, SystemRowPolicy, SystemScan, SystemSequence, SystemSettingsProfile,
    SystemStorageCache, SystemStorageConnection, SystemStoragePolicy, SystemTransaction,
    SystemTrigger, SystemTtlPartInfo, SystemTtlRangeInfo, SystemUser, Totals, TransactionSource,
};
use coordinator_types::{DataType, DatabaseId, Result, Row, SystemError, Value};

use crate::RowCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::ops::with_outer;
use crate::runtime::Runtime;

/**
 * Build the scan of the system table `node` names. Emits `outer ++ <the table's
 * columns>`, a column outside `node.columns` NULL.
 *
 * # Errors
 *
 * Never returns `Err`: the scan opens on the first pull, whose errors surface from
 * `next_row`.
 */
pub(crate) fn system_table_scan<'e>(
    node: &'e SystemTableScan,
    env: Env<'e>,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    Ok(Box::new(SystemScanCursor {
        node,
        env,
        outer,
        scan: None,
        rows: Vec::new().into_iter(),
    }))
}

/** The state behind [`system_table_scan`]. */
struct SystemScanCursor<'e> {
    /** The plan leaf: the table, its key terms, the columns read. */
    node: &'e SystemTableScan,
    /** The statement's catalog and storage. */
    env: Env<'e>,
    /** Correlation prefix: the key terms' registers and the emitted row prefix. */
    outer: &'e [Value],
    /** The open scan; `None` until the first pull. */
    scan: Option<SystemScan<'e>>,
    /** The rows of the current object not yet returned. */
    rows: std::vec::IntoIter<Row>,
}

impl RowCursor for SystemScanCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if self.scan.is_none() {
            self.open(rt)?;
        }
        let ctx = StorageSystem::new(self.env.catalog, self.env.storage)
            .with_connection_source(rt.connection_source())
            .with_storage_connection_source(rt.storage_connection_source())
            .with_node_source(rt.node_source())
            .with_replication_source(rt.replication_source())
            .with_metastore_source(rt.metastore_source())
            .with_transaction_source(rt.transaction_source())
            .with_distributed_transaction_source(rt.distributed_transaction_source())
            .with_mv_refresh_source(rt.mv_refresh_source())
            .with_async_insert_source(rt.async_insert_source())
            .with_backup_source(rt.backup_source())
            .with_access_source(rt.access_source())
            .with_temp_sequence_store(Some(rt.temp_sequence_store()))
            .with_zero_error_values(rt.query_settings().system_events_show_zero_values)
            .with_process_list(rt.process_list())
            .with_user_scope(rt.system_user_scope())
            .with_access_user_scope(rt.access_user_scope())
            .with_client_quota_key(rt.client_quota_key())
            .with_table_function_resources(rt.table_function_resources());
        let scan = self.scan.as_mut().expect("opened above");
        loop {
            if let Some(local) = self.rows.next() {
                debug_assert_eq!(
                    local.len(),
                    self.node.column_count,
                    "a system table row is its columns"
                );
                return Ok(Some(with_outer(self.outer, local)));
            }
            let mut rows = Vec::new();
            if !scan.next_rows(&ctx, &mut rows)? {
                return Ok(None);
            }
            self.rows = rows.into_iter();
        }
    }
}

impl SystemScanCursor<'_> {
    /**
     * Evaluate the key terms against `outer` into a [`SystemFilter`] and open the scan:
     * each term allows the names among its values that are not NULL.
     *
     * # Errors
     *
     * The errors of evaluating a key value and of listing the objects.
     */
    fn open(&mut self, rt: &mut Runtime) -> Result<()> {
        let mut filter = SystemFilter::all();
        {
            let mut ctx = EvalCtx {
                rt,
                env: self.env,
                outer: self.outer,
            };
            for key in &self.node.keys {
                let mut names = Vec::with_capacity(key.values.len());
                for value in &key.values {
                    if let Value::String(bytes) = eval(value, self.outer, &mut ctx)? {
                        names.push(bytes.into_vec());
                    }
                }
                filter.restrict(key.column, names);
            }
        }
        let ctx = StorageSystem::new(self.env.catalog, self.env.storage)
            .with_connection_source(rt.connection_source())
            .with_storage_connection_source(rt.storage_connection_source())
            .with_node_source(rt.node_source())
            .with_replication_source(rt.replication_source())
            .with_metastore_source(rt.metastore_source())
            .with_transaction_source(rt.transaction_source())
            .with_distributed_transaction_source(rt.distributed_transaction_source())
            .with_mv_refresh_source(rt.mv_refresh_source())
            .with_async_insert_source(rt.async_insert_source())
            .with_backup_source(rt.backup_source())
            .with_access_source(rt.access_source())
            .with_temp_sequence_store(Some(rt.temp_sequence_store()))
            .with_zero_error_values(rt.query_settings().system_events_show_zero_values)
            .with_process_list(rt.process_list())
            .with_user_scope(rt.system_user_scope())
            .with_access_user_scope(rt.access_user_scope())
            .with_client_quota_key(rt.client_quota_key())
            .with_table_function_resources(rt.table_function_resources());
        self.scan = Some(SystemScan::open(
            self.node.table,
            &ctx,
            &filter,
            self.node.columns.as_deref(),
        )?);
        Ok(())
    }
}

pub struct StorageSystem<'e, 'c> {
    /** The statement's catalog. */
    catalog: &'e dyn Catalog,
    /** The statement's storage. */
    storage: StorageView<'e>,
    /** The server connection registry, absent for embedded connections. */
    connections: Option<&'c dyn ConnectionSource>,
    /** The server cluster node registry, absent for standalone or embedded connections. */
    nodes: Option<&'c dyn NodeSource>,
    /** The server replication status registry, absent for standalone or embedded connections. */
    replication: Option<&'c dyn ReplicationSource>,
    metastore: Option<&'c dyn MetastoreSource>,
    /** Active explicit transactions registry, absent if unset. */
    transactions: Option<&'c dyn TransactionSource>,
    /** Active distributed 2PC transactions registry, absent if unset. */
    distributed_transactions: Option<&'c dyn DistributedTransactionSource>,
    /** Materialized view refresh status registry, absent if unset. */
    mv_refreshes: Option<&'c dyn MvRefreshSource>,
    /** Async insert queue snapshot source (`system.async_inserts`), absent if unset. */
    async_inserts: Option<&'c dyn AsyncInsertSource>,
    /** Online backup/restore job snapshot source (`system.backups`), absent if unset. */
    backups: Option<&'c dyn BackupSource>,
    /** RBAC state snapshot source (`system.{users, roles, role_grants, grants}`), absent if unset. */
    access_source: Option<&'c dyn AccessSource>,
    /** External S3/R2 connections registry (`system.storage_connections`), absent if unset. */
    storage_connections: Option<&'c dyn StorageConnectionSource>,
    /** Session-scoped temporary sequence state store, absent if unset. */
    temp_sequences: Option<&'c SequenceStateStore>,
    /** The running-query registry. */
    processes: Option<&'c ProcessList>,
    /** Whether `system.errors` includes untouched counters. */
    show_zero_errors: bool,
    /** The statement's input cache and memory budget for view schema expansion. */
    resources: std::sync::Arc<coordinator_functions::TableFunctionBindResources>,
    /** Optional authenticated-user filter applied to `client_connections` and `running_queries`. */
    user_scope: Option<&'c str>,
    /** Optional authenticated-user filter applied to RBAC system tables (`users`, `roles`, `row_policies`, `settings_profiles`, `quotas`, `quota_usage`, ...). */
    access_user_scope: Option<&'c str>,
    /** Client-supplied quota key (`ClientInfo::quota_key`) used when scoping `system.quota_usage`. */
    client_quota_key: &'c str,
}

impl<'e> StorageSystem<'e, 'static> {
    /** The context over `catalog` and `storage`, which must be of the same snapshot. */
    pub fn new(catalog: &'e dyn Catalog, storage: StorageView<'e>) -> StorageSystem<'e, 'static> {
        StorageSystem {
            catalog,
            storage,
            connections: None,
            nodes: None,
            replication: None,
            metastore: None,
            transactions: None,
            distributed_transactions: None,
            mv_refreshes: None,
            async_inserts: None,
            backups: None,
            access_source: None,
            storage_connections: None,
            temp_sequences: None,
            processes: None,
            show_zero_errors: false,
            resources: std::sync::Arc::new(
                coordinator_functions::TableFunctionBindResources::default(),
            ),
            user_scope: None,
            access_user_scope: None,
            client_quota_key: "",
        }
    }
}

impl<'e, 'c> StorageSystem<'e, 'c> {
    /** Include the external S3/R2 connection source in reads of `system.storage_connections`. */
    pub fn with_storage_connection_source<'s>(
        self,
        source: Option<&'s dyn StorageConnectionSource>,
    ) -> StorageSystem<'e, 's>
    where
        'c: 's,
    {
        StorageSystem {
            catalog: self.catalog,
            storage: self.storage,
            connections: self.connections,
            nodes: self.nodes,
            replication: self.replication,
            metastore: self.metastore,
            transactions: self.transactions,
            distributed_transactions: self.distributed_transactions,
            mv_refreshes: self.mv_refreshes,
            async_inserts: self.async_inserts,
            backups: self.backups,
            storage_connections: source,
            temp_sequences: self.temp_sequences,
            processes: self.processes,
            show_zero_errors: self.show_zero_errors,
            resources: self.resources,
            access_source: self.access_source,
            user_scope: self.user_scope,
            access_user_scope: self.access_user_scope,
            client_quota_key: self.client_quota_key,
        }
    }

    /** Include the server registry in reads of `system.client_connections`. */
    pub fn with_connection_source<'s>(
        self,
        source: Option<&'s dyn ConnectionSource>,
    ) -> StorageSystem<'e, 's>
    where
        'c: 's,
    {
        StorageSystem {
            catalog: self.catalog,
            storage: self.storage,
            connections: source,
            nodes: self.nodes,
            replication: self.replication,
            metastore: self.metastore,
            transactions: self.transactions,
            distributed_transactions: self.distributed_transactions,
            mv_refreshes: self.mv_refreshes,
            async_inserts: self.async_inserts,
            backups: self.backups,
            storage_connections: self.storage_connections,
            temp_sequences: self.temp_sequences,
            processes: self.processes,
            show_zero_errors: self.show_zero_errors,
            resources: self.resources,
            access_source: self.access_source,
            user_scope: self.user_scope,
            access_user_scope: self.access_user_scope,
            client_quota_key: self.client_quota_key,
        }
    }

    /** Include the server cluster node source in reads of `system.nodes`. */
    pub fn with_node_source<'s>(self, source: Option<&'s dyn NodeSource>) -> StorageSystem<'e, 's>
    where
        'c: 's,
    {
        StorageSystem {
            catalog: self.catalog,
            storage: self.storage,
            connections: self.connections,
            nodes: source,
            replication: self.replication,
            metastore: self.metastore,
            transactions: self.transactions,
            distributed_transactions: self.distributed_transactions,
            mv_refreshes: self.mv_refreshes,
            async_inserts: self.async_inserts,
            backups: self.backups,
            storage_connections: self.storage_connections,
            temp_sequences: self.temp_sequences,
            processes: self.processes,
            show_zero_errors: self.show_zero_errors,
            resources: self.resources,
            access_source: self.access_source,
            user_scope: self.user_scope,
            access_user_scope: self.access_user_scope,
            client_quota_key: self.client_quota_key,
        }
    }

    /** Include the server replication status source in reads of `system.replication_status`. */
    pub fn with_replication_source<'s>(
        self,
        source: Option<&'s dyn ReplicationSource>,
    ) -> StorageSystem<'e, 's>
    where
        'c: 's,
    {
        StorageSystem {
            catalog: self.catalog,
            storage: self.storage,
            connections: self.connections,
            nodes: self.nodes,
            replication: source,
            metastore: self.metastore,
            transactions: self.transactions,
            distributed_transactions: self.distributed_transactions,
            mv_refreshes: self.mv_refreshes,
            async_inserts: self.async_inserts,
            backups: self.backups,
            storage_connections: self.storage_connections,
            temp_sequences: self.temp_sequences,
            processes: self.processes,
            show_zero_errors: self.show_zero_errors,
            resources: self.resources,
            access_source: self.access_source,
            user_scope: self.user_scope,
            access_user_scope: self.access_user_scope,
            client_quota_key: self.client_quota_key,
        }
    }

    /** Include the server Raft metastore source in reads of `system.metastore`. */
    pub fn with_metastore_source<'s>(
        self,
        source: Option<&'s dyn MetastoreSource>,
    ) -> StorageSystem<'e, 's>
    where
        'c: 's,
    {
        StorageSystem {
            catalog: self.catalog,
            storage: self.storage,
            connections: self.connections,
            nodes: self.nodes,
            replication: self.replication,
            metastore: source,
            transactions: self.transactions,
            distributed_transactions: self.distributed_transactions,
            mv_refreshes: self.mv_refreshes,
            async_inserts: self.async_inserts,
            backups: self.backups,
            storage_connections: self.storage_connections,
            temp_sequences: self.temp_sequences,
            processes: self.processes,
            show_zero_errors: self.show_zero_errors,
            resources: self.resources,
            access_source: self.access_source,
            user_scope: self.user_scope,
            access_user_scope: self.access_user_scope,
            client_quota_key: self.client_quota_key,
        }
    }

    /** Include the active-transaction source in reads of `system.transactions`. */
    pub fn with_transaction_source<'s>(
        self,
        source: Option<&'s dyn TransactionSource>,
    ) -> StorageSystem<'e, 's>
    where
        'c: 's,
    {
        StorageSystem {
            catalog: self.catalog,
            storage: self.storage,
            connections: self.connections,
            nodes: self.nodes,
            replication: self.replication,
            metastore: self.metastore,
            transactions: source,
            distributed_transactions: self.distributed_transactions,
            mv_refreshes: self.mv_refreshes,
            async_inserts: self.async_inserts,
            backups: self.backups,
            storage_connections: self.storage_connections,
            temp_sequences: self.temp_sequences,
            processes: self.processes,
            show_zero_errors: self.show_zero_errors,
            resources: self.resources,
            access_source: self.access_source,
            user_scope: self.user_scope,
            access_user_scope: self.access_user_scope,
            client_quota_key: self.client_quota_key,
        }
    }

    /** Include the distributed-transaction source in reads of `system.distributed_transactions`. */
    pub fn with_distributed_transaction_source<'s>(
        self,
        source: Option<&'s dyn DistributedTransactionSource>,
    ) -> StorageSystem<'e, 's>
    where
        'c: 's,
    {
        StorageSystem {
            catalog: self.catalog,
            storage: self.storage,
            connections: self.connections,
            nodes: self.nodes,
            replication: self.replication,
            metastore: self.metastore,
            transactions: self.transactions,
            distributed_transactions: source,
            mv_refreshes: self.mv_refreshes,
            async_inserts: self.async_inserts,
            backups: self.backups,
            storage_connections: self.storage_connections,
            temp_sequences: self.temp_sequences,
            processes: self.processes,
            show_zero_errors: self.show_zero_errors,
            resources: self.resources,
            access_source: self.access_source,
            user_scope: self.user_scope,
            access_user_scope: self.access_user_scope,
            client_quota_key: self.client_quota_key,
        }
    }

    /** Include the materialized view refresh source in reads of `system.materialized_view_refreshes`. */
    pub fn with_mv_refresh_source<'s>(
        self,
        source: Option<&'s dyn MvRefreshSource>,
    ) -> StorageSystem<'e, 's>
    where
        'c: 's,
    {
        StorageSystem {
            catalog: self.catalog,
            storage: self.storage,
            connections: self.connections,
            nodes: self.nodes,
            replication: self.replication,
            metastore: self.metastore,
            transactions: self.transactions,
            distributed_transactions: self.distributed_transactions,
            mv_refreshes: source,
            async_inserts: self.async_inserts,
            backups: self.backups,
            storage_connections: self.storage_connections,
            temp_sequences: self.temp_sequences,
            processes: self.processes,
            show_zero_errors: self.show_zero_errors,
            resources: self.resources,
            access_source: self.access_source,
            user_scope: self.user_scope,
            access_user_scope: self.access_user_scope,
            client_quota_key: self.client_quota_key,
        }
    }

    /** Include the async insert queue source in reads of `system.async_inserts`. */
    pub fn with_async_insert_source<'s>(
        self,
        source: Option<&'s dyn AsyncInsertSource>,
    ) -> StorageSystem<'e, 's>
    where
        'c: 's,
    {
        StorageSystem {
            catalog: self.catalog,
            storage: self.storage,
            connections: self.connections,
            nodes: self.nodes,
            replication: self.replication,
            metastore: self.metastore,
            transactions: self.transactions,
            distributed_transactions: self.distributed_transactions,
            mv_refreshes: self.mv_refreshes,
            async_inserts: source,
            backups: self.backups,
            storage_connections: self.storage_connections,
            temp_sequences: self.temp_sequences,
            processes: self.processes,
            show_zero_errors: self.show_zero_errors,
            resources: self.resources,
            access_source: self.access_source,
            user_scope: self.user_scope,
            access_user_scope: self.access_user_scope,
            client_quota_key: self.client_quota_key,
        }
    }

    /** Include the online backup/restore job source in reads of `system.backups`. */
    pub fn with_backup_source<'s>(
        self,
        source: Option<&'s dyn BackupSource>,
    ) -> StorageSystem<'e, 's>
    where
        'c: 's,
    {
        StorageSystem {
            catalog: self.catalog,
            storage: self.storage,
            connections: self.connections,
            nodes: self.nodes,
            replication: self.replication,
            metastore: self.metastore,
            transactions: self.transactions,
            distributed_transactions: self.distributed_transactions,
            mv_refreshes: self.mv_refreshes,
            async_inserts: self.async_inserts,
            backups: source,
            storage_connections: self.storage_connections,
            temp_sequences: self.temp_sequences,
            processes: self.processes,
            show_zero_errors: self.show_zero_errors,
            resources: self.resources,
            access_source: self.access_source,
            user_scope: self.user_scope,
            access_user_scope: self.access_user_scope,
            client_quota_key: self.client_quota_key,
        }
    }

    /** Include the session-scoped temporary sequence state store in reads of `system.sequences`. */
    pub fn with_temp_sequence_store<'s>(
        self,
        store: Option<&'s SequenceStateStore>,
    ) -> StorageSystem<'e, 's>
    where
        'c: 's,
    {
        StorageSystem {
            catalog: self.catalog,
            storage: self.storage,
            connections: self.connections,
            nodes: self.nodes,
            replication: self.replication,
            metastore: self.metastore,
            transactions: self.transactions,
            distributed_transactions: self.distributed_transactions,
            mv_refreshes: self.mv_refreshes,
            async_inserts: self.async_inserts,
            backups: self.backups,
            storage_connections: self.storage_connections,
            temp_sequences: store,
            processes: self.processes,
            show_zero_errors: self.show_zero_errors,
            resources: self.resources,
            access_source: self.access_source,
            user_scope: self.user_scope,
            access_user_scope: self.access_user_scope,
            client_quota_key: self.client_quota_key,
        }
    }

    /** Include untouched counters in reads of `system.errors`. */
    pub fn with_zero_error_values(mut self, show: bool) -> Self {
        self.show_zero_errors = show;
        self
    }

    /** Include the running-query registry in reads of `system.running_queries`. */
    pub fn with_process_list(mut self, processes: &'c ProcessList) -> Self {
        self.processes = Some(processes);
        self
    }

    /** Reuse the statement's input cache and budget in schema-only view expansion. */
    pub fn with_table_function_resources(
        mut self,
        resources: std::sync::Arc<coordinator_functions::TableFunctionBindResources>,
    ) -> Self {
        self.resources = resources;
        self
    }

    /** Include the RBAC source in reads of `system.{users, roles, role_grants, grants}`. */
    pub fn with_access_source<'s>(
        self,
        source: Option<&'s dyn AccessSource>,
    ) -> StorageSystem<'e, 's>
    where
        'c: 's,
    {
        StorageSystem {
            catalog: self.catalog,
            storage: self.storage,
            connections: self.connections,
            nodes: self.nodes,
            replication: self.replication,
            metastore: self.metastore,
            transactions: self.transactions,
            distributed_transactions: self.distributed_transactions,
            mv_refreshes: self.mv_refreshes,
            async_inserts: self.async_inserts,
            backups: self.backups,
            access_source: source,
            storage_connections: self.storage_connections,
            temp_sequences: self.temp_sequences,
            processes: self.processes,
            show_zero_errors: self.show_zero_errors,
            resources: self.resources,
            user_scope: self.user_scope,
            access_user_scope: self.access_user_scope,
            client_quota_key: self.client_quota_key,
        }
    }

    /** Restrict `system.client_connections` and `system.running_queries` to `user`. */
    pub fn with_user_scope(mut self, user: Option<&'c str>) -> Self {
        self.user_scope = user;
        self
    }

    /** Restrict RBAC system tables (`users`, `roles`, `row_policies`, `settings_profiles`, `quotas`, `quota_usage`, ...) to `user`, or `None` for full visibility. */
    pub fn with_access_user_scope(mut self, user: Option<&'c str>) -> Self {
        self.access_user_scope = user;
        self
    }

    /** Set the client quota key used when filtering `system.quota_usage` for a scoped user. */
    pub fn with_client_quota_key(mut self, key: &'c str) -> Self {
        self.client_quota_key = key;
        self
    }
}

impl<'e, 'c> SystemContext<'e> for StorageSystem<'e, 'c> {
    fn catalog(&self) -> &'e dyn Catalog {
        self.catalog
    }

    fn connections(&self) -> Vec<SystemConnection> {
        let mut list = self
            .connections
            .as_ref()
            .map_or_else(Vec::new, |source| source.snapshot());
        if let Some(user) = self.user_scope {
            list.retain(|conn| conn.user == user);
        }
        list
    }

    fn nodes(&self) -> Vec<SystemNode> {
        self.nodes
            .as_ref()
            .map_or_else(Vec::new, |source| source.snapshot())
    }

    fn replication_status(&self) -> Vec<SystemReplicationStatus> {
        self.replication
            .as_ref()
            .map_or_else(Vec::new, |source| source.snapshot())
    }

    fn metastore(&self) -> Vec<SystemMetastore> {
        self.metastore
            .as_ref()
            .map_or_else(Vec::new, |source| source.snapshot())
    }

    fn transactions(&self) -> Vec<SystemTransaction> {
        let mut list = self
            .transactions
            .as_ref()
            .map_or_else(Vec::new, |source| source.snapshot());
        if let Some(user) = self.user_scope {
            list.retain(|tx| tx.user == user);
        }
        list
    }

    fn distributed_transactions(&self) -> Vec<SystemDistributedTransaction> {
        self.distributed_transactions
            .as_ref()
            .map_or_else(Vec::new, |source| source.snapshot())
    }

    fn mv_refreshes(&self) -> Vec<SystemMvRefresh> {
        self.mv_refreshes
            .as_ref()
            .map_or_else(Vec::new, |source| source.snapshot(self.catalog))
    }

    fn async_inserts(&self) -> Vec<SystemAsyncInsert> {
        self.async_inserts
            .as_ref()
            .map_or_else(Vec::new, |source| source.snapshot())
    }

    fn backups(&self) -> Vec<SystemBackup> {
        let mut list = self
            .backups
            .as_ref()
            .map_or_else(Vec::new, |source| source.snapshot());
        if let Some(user) = self.user_scope {
            list.retain(|job| job.user_name == user);
        }
        list
    }

    fn users(&self) -> Vec<SystemUser> {
        self.access_source
            .as_ref()
            .map_or_else(Vec::new, |source| source.users(self.access_user_scope))
    }

    fn roles(&self) -> Vec<SystemRole> {
        self.access_source
            .as_ref()
            .map_or_else(Vec::new, |source| source.roles(self.access_user_scope))
    }

    fn role_grants(&self) -> Vec<SystemRoleGrant> {
        self.access_source.as_ref().map_or_else(Vec::new, |source| {
            source.role_grants(self.access_user_scope)
        })
    }

    fn grants(&self) -> Vec<SystemGrant> {
        self.access_source
            .as_ref()
            .map_or_else(Vec::new, |source| source.grants(self.access_user_scope))
    }

    fn row_policies(&self) -> Vec<SystemRowPolicy> {
        self.access_source.as_ref().map_or_else(Vec::new, |source| {
            source.row_policies(self.access_user_scope)
        })
    }

    fn settings_profiles(&self) -> Vec<SystemSettingsProfile> {
        self.access_source.as_ref().map_or_else(Vec::new, |source| {
            source.settings_profiles(self.access_user_scope)
        })
    }

    fn quotas(&self) -> Vec<SystemQuota> {
        self.access_source
            .as_ref()
            .map_or_else(Vec::new, |source| source.quotas(self.access_user_scope))
    }

    fn quota_usage(&self) -> Vec<SystemQuotaUsage> {
        self.access_source.as_ref().map_or_else(Vec::new, |source| {
            source.quota_usage(self.access_user_scope, self.client_quota_key)
        })
    }

    fn sequences(&self) -> Result<Vec<SystemSequence>> {
        let files = self.storage.session.files();
        let persistent_store = SequenceStateStore::of(files);
        let mut out = Vec::new();
        for db in self.catalog.databases() {
            if db.temporary {
                continue;
            }
            for def in self.catalog.sequences_in(db.id)? {
                let state = persistent_store.inspect(Some(files), def)?;
                let owned_by_table = def
                    .owned_by_table_uuid
                    .and_then(|uuid| self.catalog.table_by_uuid(uuid))
                    .map(|t| t.name.clone())
                    .unwrap_or_default();
                let owned_by_column = def.owned_by_column.clone().unwrap_or_default();
                let create_statement = coordinator_sql::format_create_sequence(
                    &def.to_create_ast(Some(&db.name), false, false),
                    coordinator_sql::Layout::OneLine,
                );
                out.push(SystemSequence {
                    database_name: db.name.clone(),
                    sequence_name: def.name.clone(),
                    uuid: def.uuid,
                    is_session_scoped: false,
                    data_type: def.data_type.to_string(),
                    start_value: def.start_value,
                    min_value: def.min_value,
                    max_value: def.max_value,
                    increment_by: def.increment,
                    cache_size: def.cache,
                    cycle: def.cycle,
                    last_value: state.is_called.then_some(state.current),
                    is_called: state.is_called,
                    owned_by_table,
                    owned_by_column,
                    create_statement,
                });
            }
        }
        for def in self.catalog.sequences_in(DatabaseId::TEMPORARY)? {
            let state = match self.temp_sequences {
                Some(store) => store.inspect(None, def)?,
                None => coordinator_catalog::SequenceRuntimeState {
                    current: def.start_value,
                    is_called: false,
                    logged_limit: def.start_value,
                    logged_is_called: false,
                },
            };
            let owned_by_table = def
                .owned_by_table_uuid
                .and_then(|uuid| self.catalog.table_by_uuid(uuid))
                .map(|t| t.name.clone())
                .unwrap_or_default();
            let owned_by_column = def.owned_by_column.clone().unwrap_or_default();
            let create_statement = coordinator_sql::format_create_sequence(
                &def.to_create_ast(None, true, false),
                coordinator_sql::Layout::OneLine,
            );
            out.push(SystemSequence {
                database_name: String::new(),
                sequence_name: def.name.clone(),
                uuid: def.uuid,
                is_session_scoped: true,
                data_type: def.data_type.to_string(),
                start_value: def.start_value,
                min_value: def.min_value,
                max_value: def.max_value,
                increment_by: def.increment,
                cache_size: def.cache,
                cycle: def.cycle,
                last_value: state.is_called.then_some(state.current),
                is_called: state.is_called,
                owned_by_table,
                owned_by_column,
                create_statement,
            });
        }
        Ok(out)
    }

    fn triggers(&self) -> Result<Vec<SystemTrigger>> {
        let mut out = Vec::new();
        for db in self.catalog.databases() {
            if db.temporary {
                continue;
            }
            for def in self.catalog.triggers_in(db.id)? {
                let create_statement = def
                    .show_create_sql(Some(&db.name))
                    .unwrap_or_else(|_| def.sql.clone());
                out.push(SystemTrigger {
                    database_name: db.name.clone(),
                    trigger_name: def.name.clone(),
                    uuid: def.uuid,
                    table_name: def.table_name.clone(),
                    table_uuid: def.table_uuid,
                    timing: def.timing_str().to_owned(),
                    events: def.event_labels(),
                    level: def.level_str().to_owned(),
                    enabled: def.enabled,
                    is_session_scoped: false,
                    create_statement,
                });
            }
        }
        for def in self.catalog.triggers_in(DatabaseId::TEMPORARY)? {
            let create_statement = def
                .show_create_sql(None)
                .unwrap_or_else(|_| def.sql.clone());
            out.push(SystemTrigger {
                database_name: String::new(),
                trigger_name: def.name.clone(),
                uuid: def.uuid,
                table_name: def.table_name.clone(),
                table_uuid: def.table_uuid,
                timing: def.timing_str().to_owned(),
                events: def.event_labels(),
                level: def.level_str().to_owned(),
                enabled: def.enabled,
                is_session_scoped: true,
                create_statement,
            });
        }
        Ok(out)
    }

    fn procedures(&self) -> Result<Vec<SystemProcedure>> {
        let mut out = Vec::new();
        for db in self.catalog.databases() {
            if db.temporary {
                continue;
            }
            for def in self.catalog.procedures_in(db.id)? {
                let create_statement = def
                    .show_create_sql(Some(&db.name))
                    .unwrap_or_else(|_| def.sql.clone());
                out.push(SystemProcedure {
                    database_name: db.name.clone(),
                    procedure_name: def.name.clone(),
                    uuid: def.uuid,
                    parameters: def.parameter_summary(),
                    parameter_count: u32::try_from(def.params.len()).unwrap_or(u32::MAX),
                    create_statement,
                });
            }
        }
        Ok(out)
    }

    fn processes(&self) -> Vec<SystemProcess> {
        let mut list = self.processes.map_or_else(Vec::new, ProcessList::snapshot);
        if let Some(user) = self.user_scope {
            list.retain(|proc| proc.user == user);
        }
        list
    }

    fn errors(&self, names: Option<&[Vec<u8>]>) -> Vec<SystemError> {
        coordinator_types::error_snapshot(self.show_zero_errors, names)
    }

    fn disks(&self) -> Result<Vec<SystemDisk>> {
        let Some(root) = self.catalog.data_path() else {
            return Ok(Vec::new());
        };
        let files = self.storage.session.files();
        let mut disks = Vec::new();
        for name in files.disk_names() {
            let Some(info) = files.disk_info(&name)? else {
                continue;
            };
            let mut path = info.path;
            if path.is_empty() && name == "default" {
                path = root.to_string_lossy().into_owned();
            }
            if !path.is_empty() && !path.ends_with('/') {
                path.push('/');
            }
            disks.push(SystemDisk {
                name,
                path,
                free_space: info.free_space,
                total_space: info.total_space,
                disk_type: info.disk_type.as_str().to_string(),
                object_store_kind: info.object_store_kind.as_str().to_string(),
                metadata_store_kind: info.metadata_store_kind.as_str().to_string(),
                encrypts_data: info.encrypts_data,
                read_only: info.read_only,
                write_once: info.write_once,
                uses_network: info.uses_network,
                has_failed: info.has_failed,
                cache_directory: info.cache_directory,
            });
        }
        Ok(disks)
    }

    fn storage_connections(&self) -> Vec<SystemStorageConnection> {
        self.storage_connections
            .map(|src| src.snapshot())
            .unwrap_or_default()
    }

    fn storage_caches(&self) -> Result<Vec<SystemStorageCache>> {
        Ok(self
            .storage
            .session
            .files()
            .storage_cache_stats()
            .into_iter()
            .map(|c| SystemStorageCache {
                disk_name: c.disk_name,
                cache_directory: c.cache_directory,
                max_bytes: c.max_bytes,
                used_bytes: c.used_bytes,
                entries: c.entries,
                hits: c.hits,
                misses: c.misses,
                evictions: c.evictions,
                remote_get_requests: c.remote_get_requests,
                remote_get_bytes: c.remote_get_bytes,
                remote_put_requests: c.remote_put_requests,
                remote_put_bytes: c.remote_put_bytes,
                remote_delete_requests: c.remote_delete_requests,
                single_flight_dedups: c.single_flight_dedups,
            })
            .collect())
    }

    fn storage_policies(&self) -> Result<Vec<SystemStoragePolicy>> {
        Ok(self
            .storage
            .session
            .files()
            .storage_policies()
            .into_iter()
            .map(|policy| SystemStoragePolicy {
                name: policy.name,
                volume: policy.volume,
                disks: policy.disks,
            })
            .collect())
    }

    fn recorded_settings(&self, db: DatabaseId, table: &TableDef) -> Result<Vec<Setting>> {
        Ok(self.storage.engine(db, table)?.recorded_settings())
    }

    fn totals(&self, db: DatabaseId, table: &TableDef) -> Result<Totals> {
        let opened = self.storage.table(self.catalog, db, table)?;
        let ctx = self.storage.read(db)?;
        Ok(Totals {
            rows: opened.total_rows(ctx)?,
            bytes: opened.total_bytes(ctx)?,
        })
    }

    fn mutations(&self, db: DatabaseId, table: &TableDef) -> Result<Vec<SystemMutation>> {
        let opened = self.storage.table(self.catalog, db, table)?;
        let mutations = opened.mutations(self.storage.read(db)?)?;
        Ok(mutations
            .into_iter()
            .map(|m| SystemMutation {
                mutation_id: m.mutation_id,
                command: m.command,
                create_time: m.create_time,
                finish_time: m.finish_time,
                version: m.version,
                parts_in_progress: m.parts_in_progress,
                parts_to_do: m.parts_to_do,
                postpone_reasons: m.postpone_reasons,
                is_done: m.is_done,
                latest_failed_part: m.latest_failed_part,
                latest_fail_time: m.latest_fail_time,
                latest_fail_reason: m.latest_fail_reason,
                latest_fail_code: m.latest_fail_code,
            })
            .collect())
    }

    fn on_read_counts(
        &self,
        db: DatabaseId,
        table: &TableDef,
    ) -> Result<coordinator_system::OnReadCounts> {
        let opened = self.storage.table(self.catalog, db, table)?;
        let counts = opened.on_read_counts(self.storage.read(db)?)?;
        Ok(coordinator_system::OnReadCounts {
            data: counts.data,
            columns: counts.columns,
            metadata: counts.metadata,
        })
    }

    fn parts(&self, db: DatabaseId, table: &TableDef) -> Result<Option<Vec<SystemPart>>> {
        let opened = self.storage.table(self.catalog, db, table)?;
        let Some(parts) = opened.parts(self.storage.read(db)?)? else {
            return Ok(None);
        };
        let files = self.storage.session.files();
        Ok(Some(
            parts
                .into_iter()
                .map(|p| {
                    let root = files.disk_path(&p.disk_name)?;
                    let path = if root.is_empty() {
                        String::new()
                    } else {
                        std::path::Path::new(&root)
                            .join(&p.dir)
                            .join("")
                            .to_string_lossy()
                            .into_owned()
                    };
                    Ok(SystemPart {
                        name: p.name,
                        partition_id: p.partition_id,
                        partition_value: p.partition_value,
                        rows: p.rows,
                        bytes_on_disk: p.bytes_on_disk,
                        level: p.level,
                        min_block_number: p.min_block_number,
                        max_block_number: p.max_block_number,
                        marks: p.marks,
                        modification_time: p.modification_time,
                        has_lightweight_delete: p.has_lightweight_delete,
                        dir: p.dir,
                        path,
                        active: p.active,
                        remove_time: p.remove_time,
                        data_version: p.data_version,
                        reference_count: p.reference_count,
                        compression_codec: p.compression_codec,
                        disk_name: p.disk_name,
                        ttl: ttl_info(p.ttl),
                    })
                })
                .collect::<Result<Vec<_>>>()?,
        ))
    }

    fn part_sizes(
        &self,
        db: DatabaseId,
        table: &TableDef,
        part: &str,
    ) -> Result<Option<PartSizes>> {
        let opened = self.storage.table(self.catalog, db, table)?;
        let Some(sizes) = opened.part_sizes(self.storage.read(db)?, part)? else {
            return Ok(None);
        };
        Ok(Some(PartSizes {
            data_compressed_bytes: sizes.data_compressed_bytes,
            data_uncompressed_bytes: sizes.data_uncompressed_bytes,
            marks_bytes: sizes.marks_bytes,
            primary_key_bytes: sizes.primary_key_bytes,
            projection_names: sizes.projection_names,
            skipping_index_bytes: sizes.skipping_index_bytes,
            skipping_index_uncompressed_bytes: sizes.skipping_index_uncompressed_bytes,
            skipping_index_mark_bytes: sizes.skipping_index_mark_bytes,
            files: sizes.files,
            columns: sizes
                .columns
                .iter()
                .map(|c| {
                    (
                        c.column,
                        c.data_compressed_bytes,
                        c.data_uncompressed_bytes,
                        c.marks_bytes,
                    )
                })
                .collect(),
        }))
    }

    fn view_columns(&self, _db: DatabaseId, view: &ViewDef) -> Result<Vec<(String, DataType)>> {
        // The executor's one shared registry of built-ins, as its other runtime compiles use.
        static BUILTINS: std::sync::OnceLock<coordinator_functions::FunctionRegistry> =
            std::sync::OnceLock::new();
        let registry = BUILTINS.get_or_init(coordinator_functions::FunctionRegistry::builtins);
        coordinator_plan::view_columns_with_resources(
            registry,
            self.catalog,
            view,
            self.resources.clone(),
        )
    }
}

/** Convert storage lifecycle ranges into the system crate's mirror. */
fn ttl_info(info: TtlPartInfo) -> SystemTtlPartInfo {
    fn range(info: TtlRangeInfo) -> SystemTtlRangeInfo {
        SystemTtlRangeInfo {
            expression: info.expression,
            min: info.min,
            max: info.max,
        }
    }
    SystemTtlPartInfo {
        delete: info.delete.map(range),
        rows_where: info.rows_where.into_iter().map(range).collect(),
        moves: info.moves.into_iter().map(range).collect(),
        recompression: info.recompression.into_iter().map(range).collect(),
        group_by: info.group_by.into_iter().map(range).collect(),
    }
}
