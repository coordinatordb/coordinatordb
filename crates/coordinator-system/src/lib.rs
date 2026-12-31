#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod async_inserts;
mod backups;
mod column;
mod columns;
mod connections;
mod context;
mod databases;
mod disks;
mod distributed_transactions;
mod errors;
mod filter;
mod formats;
mod functions;
mod grants;
mod metastore;
mod mutations;
mod mv_refreshes;
mod nodes;
mod objects;
mod os;
mod parts;
mod procedures;
mod process_list;
mod processes;
mod quota_usage;
mod quotas;
mod registry;
mod replication_status;
mod role_grants;
mod roles;
mod row_policies;
mod scan;
mod sequences;
mod settings_profiles;
mod storage_cache;
mod storage_connections;
mod storage_policies;
mod table;
mod table_functions;
mod tables;
mod transactions;
mod triggers;
mod type_facts;
mod users;
mod values;
mod write;

#[cfg(test)]
mod tests;

pub use column::{SystemAliasKind, SystemColumn, column_position};
pub use context::{
    AccessSource, AccessSource as AccessSystemSource, AsyncInsertSource, BackupSource,
    ConnectionSource, DistributedTransactionSource, MetastoreSource, MvRefreshSource, NodeSource,
    OnReadCounts, PartSizes, ReplicationSource, StorageConnectionSource, SystemAsyncInsert,
    SystemBackup, SystemConnection, SystemContext, SystemDisk, SystemDistributedTransaction,
    SystemGrant, SystemMetastore, SystemMutation, SystemMvRefresh, SystemNode, SystemPart,
    SystemProcedure, SystemQuota, SystemQuotaUsage, SystemReplicationStatus, SystemRole,
    SystemRoleGrant, SystemRowPolicy, SystemSequence, SystemSettingsProfile, SystemStorageCache,
    SystemStorageConnection, SystemStoragePolicy, SystemTransaction, SystemTrigger,
    SystemTtlPartInfo, SystemTtlRangeInfo, SystemUser, Totals, TransactionSource,
};
/** A storage clause setting, as [`SystemContext::recorded_settings`] returns them. */
pub use coordinator_sql::Setting;
pub use filter::SystemFilter;
pub use objects::{Database, Lookup, Object, database_named, find_object, object_in};
pub use os::{ProcessMetrics, hostname, open_file_limit, process_metrics, random_bytes, thread_id};
pub use process_list::{
    ClientInfo, INTERFACE_BACKGROUND, INTERFACE_HTTP, INTERFACE_LOCAL, INTERFACE_TCP, ProcessList,
    ProfileEvent, QueryCancellation, QueryGuard, QueryId, QueryInfo, QueryStatus, QueryThreadGuard,
    SystemProcess, interface_name,
};
pub use registry::{DATABASE, SystemTableId, all, lookup};
pub use scan::SystemScan;
pub use table::{Need, SystemTable, create_query};
pub use tables::create_query_of;
pub use type_facts::TypeFacts;
pub use write::{SystemWrite, read_only_database, write_refusal};
