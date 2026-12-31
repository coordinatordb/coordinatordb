/*!
 * [`SystemContext`], what the system tables read of the connection beyond its schema,
 * and the plain structs it answers with.
 *
 * The executor implements the context over the storage of the running statement,
 * so the rows of a system table come
 * from the same snapshot as the rest of the statement. The structs here mirror the
 * storage interface's own, so this crate needs no storage dependency and the planner,
 * which binds against the schemas of this crate, gets none either.
 */

use crate::process_list::SystemProcess;
use coordinator_catalog::{Catalog, TableDef, ViewDef};
use coordinator_sql::Setting;
use coordinator_types::{DataType, DatabaseId, Result, SystemError};

/**
 * The rows and bytes of one table (`system.table_catalog.row_count`, `storage_bytes`):
 * `None` where the
 * engine does not know the number without reading the table.
 */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Totals {
    /** The rows, the ones a `DELETE` hid and a merge has not dropped included. */
    pub rows: Option<u64>,
    /** The bytes of the active parts' files, or of the rows held in memory. */
    pub bytes: Option<u64>,
}

/** Non-secret metadata for one `<connections>` entry (`system.storage_connections`). */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemStorageConnection {
    pub connection_name: String,
    pub store_kind: String,
    pub bucket: String,
    pub prefix: String,
    pub endpoint: String,
    pub region: String,
    pub account_id: String,
    pub jurisdiction: String,
    pub auth_mode: String,
    pub read_only: bool,
    pub multipart_chunk_size: u64,
    pub max_concurrency: usize,
    pub request_timeout_ms: u64,
    pub max_retries: usize,
}

/** Provider trait implemented by the server/engine to expose `system.storage_connections`. */
pub trait StorageConnectionSource: Send + Sync {
    fn snapshot(&self) -> Vec<SystemStorageConnection>;
}

/** One command of one mutation of a table: a row of `system.table_changes`. */
#[derive(Debug, Clone, Default)]
pub struct SystemMutation {
    /** The mutation's id, its file's name. */
    pub mutation_id: String,
    /** The command's text, in parentheses. */
    pub command: String,
    /** When it was submitted, in seconds since the Unix epoch. */
    pub create_time: u64,
    /** When it finished, in seconds since the Unix epoch; 0 when not, or after a restart. */
    pub finish_time: u64,
    /** The number it took from the table's block counter. */
    pub version: u64,
    /** The parts being mutated by it now. */
    pub parts_in_progress: Vec<String>,
    /** The parts it has yet to reach. */
    pub parts_to_do: Vec<String>,
    /** Why a part waits instead of being mutated. */
    pub postpone_reasons: Vec<(String, String)>,
    /** Every part has reached it. */
    pub is_done: bool,
    /** The part of its latest failure; empty without one. */
    pub latest_failed_part: String,
    /** When it last failed, in seconds since the Unix epoch; 0 without a failure. */
    pub latest_fail_time: u64,
    /** Why it last failed; empty without a failure. */
    pub latest_fail_reason: String,
    /** The name of the code of its latest failure; empty without one. */
    pub latest_fail_code: String,
}

/**
 * One part of a table whose engine keeps its rows in parts, active or waiting to be removed:
 * a row of `system.data_parts`.
 *
 * # Examples
 *
 * ```
 * use coordinator_system::SystemPart;
 *
 * let part = SystemPart {
 *     name: "all_1_1_0".into(),
 *     partition_id: "all".into(),
 *     partition_value: "tuple()".into(),
 *     rows: 3,
 *     bytes_on_disk: 512,
 *     level: 0,
 *     min_block_number: 1,
 *     max_block_number: 1,
 *     marks: 2,
 *     modification_time: 1_700_000_000,
 *     has_lightweight_delete: false,
 *     dir: "7/all_1_1_0".into(),
 *     path: "/data/7/all_1_1_0".into(),
 *     active: true,
 *     remove_time: 0,
 *     data_version: 1,
 *     reference_count: 1,
 *     compression_codec: "LZ4".into(),
 *     disk_name: "default".into(),
 *     ttl: Default::default(),
 * };
 * assert_eq!(part.max_block_number - part.min_block_number + 1, 1);
 * ```
 */
/** One lifecycle expression and its expiration range in nanoseconds. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemTtlRangeInfo {
    /** The canonical lifecycle expression. */
    pub expression: String,
    /** Earliest expiration, absent for an all-NULL range. */
    pub min: Option<i128>,
    /** Latest expiration, absent for an all-NULL range. */
    pub max: Option<i128>,
}

/** Lifecycle ranges exposed independently of a storage engine. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemTtlPartInfo {
    /** The first unconditional row deletion rule. */
    pub delete: Option<SystemTtlRangeInfo>,
    /** Conditional row deletion rules. */
    pub rows_where: Vec<SystemTtlRangeInfo>,
    /** Disk and volume move rules. */
    pub moves: Vec<SystemTtlRangeInfo>,
    /** Recompression rules. */
    pub recompression: Vec<SystemTtlRangeInfo>,
    /** Rollup rules. */
    pub group_by: Vec<SystemTtlRangeInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemPart {
    /** The part's name: `<partition_id>_<min block>_<max block>_<level>[_<mutation>]`. */
    pub name: String,
    /** Canonical filesystem-safe partition ID (`"all"` for unpartitioned tables). */
    pub partition_id: String,
    /** Human-readable partition key value (`"tuple()"` for unpartitioned tables). */
    pub partition_value: String,
    /** The rows the part holds, the ones a `DELETE` hid included. */
    pub rows: u64,
    /** The total size of the part's files, in bytes. */
    pub bytes_on_disk: u64,
    /** How many merges deep the part is: 0 for a part an `INSERT` wrote. */
    pub level: u32,
    /** The first insert block the part's rows come from. */
    pub min_block_number: u64,
    /** The last insert block the part's rows come from. */
    pub max_block_number: u64,
    /** The part's granules, one mark each. */
    pub marks: u64,
    /** When the part was published, in seconds since the Unix epoch. */
    pub modification_time: u64,
    /** A `DELETE` hid rows of the part, which a merge has not dropped yet. */
    pub has_lightweight_delete: bool,
    /** The part's directory, relative to the database's `tables/` directory. */
    pub dir: String,
    /** The part's absolute directory on its configured disk, empty for an in-memory database. */
    pub path: String,
    /** The table reads the part; otherwise it was replaced, and waits to be removed. */
    pub active: bool,
    /** When the part was replaced, in seconds since the Unix epoch; 0 for an active part. */
    pub remove_time: u64,
    /** The version of the part's data: its mutation, or else its first block. */
    pub data_version: u64,
    /** The part-list reference and every live read or background lease. */
    pub reference_count: u32,
    /** The block codec recorded in the part metadata. */
    pub compression_codec: String,
    /** The configured disk holding the part. */
    pub disk_name: String,
    /** Lifecycle ranges known for this part. */
    pub ttl: SystemTtlPartInfo,
}

/**
 * The sizes of one part's files, read from the part's metadata: the size columns of
 * `system.data_parts`, and per column the part's share of the size columns of
 * `system.column_catalog`.
 */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartSizes {
    /** The bytes of the columns' data files. */
    pub data_compressed_bytes: u64,
    /** The stream bytes before compression, excluding marks and indexes. */
    pub data_uncompressed_bytes: u64,
    /** The bytes of the columns' marks files. */
    pub marks_bytes: u64,
    /** The bytes of the primary index file. */
    pub primary_key_bytes: u64,
    pub projection_names: Vec<String>,
    pub skipping_index_bytes: u64,
    pub skipping_index_uncompressed_bytes: u64,
    pub skipping_index_mark_bytes: u64,
    /** The files in the part's directory. */
    pub files: u64,
    /** Each stored column: position, compressed bytes, uncompressed bytes, marks bytes. */
    pub columns: Vec<(usize, u64, u64, u64)>,
}

/** On-read command counts of one table. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OnReadCounts {
    pub data: u64,
    pub columns: u64,
    pub metadata: u64,
}

/** One open client connection, as a row of `system.client_connections`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemConnection {
    /** Random UUID of the connection, as its 16 bytes read big-endian. */
    pub connection_id: u128,
    /** The query interface: `TCP` or `HTTP`. */
    pub protocol: String,
    /** The client IP address as 16 bytes read big-endian. */
    pub client_address: u128,
    /** The remote TCP port of the client. */
    pub client_port: u16,
    /** The local server port that accepted the socket. */
    pub server_port: u16,
    /** The authenticated user. */
    pub user: String,
    /** The running query's id; empty while the connection is idle. */
    pub query_id: String,
    /** The client application name from the handshake. */
    pub client_name: String,
    /** The client release's major version. */
    pub client_version_major: u64,
    /** The client release's minor version. */
    pub client_version_minor: u64,
    /** The client release's patch version. */
    pub client_version_patch: u64,
    /** When the server accepted the socket, in seconds since the Unix epoch. */
    pub connected_time: u64,
    /** When the latest query started; `None` before the first query. */
    pub last_query_time: Option<u64>,
}

/** One configured disk and its current capacity, as a row of `system.storage_targets`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemDisk {
    /** The disk's name in the server configuration. */
    pub name: String,
    /** The disk's mount point or remote object URI (`s3://...` / `r2://...`). */
    pub path: String,
    /** Bytes available to an unprivileged process (or virtual capacity for object storage). */
    pub free_space: u64,
    /** Total bytes in the disk's file system (or virtual capacity for object storage). */
    pub total_space: u64,
    /** Storage type (`Local`, `ObjectStorage`, `RAM`). */
    pub disk_type: String,
    /** Object storage vendor (`None`, `S3`, `R2`). */
    pub object_store_kind: String,
    /** Metadata store kind (`None`, `Local`, `LocalWithRemoteSync`). */
    pub metadata_store_kind: String,
    /** Whether the disk encrypts underlying data locally. */
    pub encrypts_data: bool,
    /** Whether writes are forbidden on this disk. */
    pub read_only: bool,
    /** Whether the disk is write-once. */
    pub write_once: bool,
    /** Whether disk I/O involves network requests. */
    pub uses_network: bool,
    /** Whether the disk is currently marked unhealthy/failed. */
    pub has_failed: bool,
    /** Local block cache directory attached to this disk, or empty if none. */
    pub cache_directory: String,
}

impl Default for SystemDisk {
    fn default() -> Self {
        Self {
            name: String::new(),
            path: String::new(),
            free_space: 0,
            total_space: 0,
            disk_type: "Local".to_string(),
            object_store_kind: "None".to_string(),
            metadata_store_kind: "None".to_string(),
            encrypts_data: false,
            read_only: false,
            write_once: false,
            uses_network: false,
            has_failed: false,
            cache_directory: String::new(),
        }
    }
}

/** Live metrics row of `system.storage_cache` for one object storage disk. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemStorageCache {
    pub disk_name: String,
    pub cache_directory: String,
    pub max_bytes: u64,
    pub used_bytes: u64,
    pub entries: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub remote_get_requests: u64,
    pub remote_get_bytes: u64,
    pub remote_put_requests: u64,
    pub remote_put_bytes: u64,
    pub remote_delete_requests: u64,
    pub single_flight_dedups: u64,
}

/** One storage policy and its volume's ordered disks. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemStoragePolicy {
    /** The policy name. */
    pub name: String,
    /** Its volume name. */
    pub volume: String,
    /** Ordered disks of the volume. */
    pub disks: Vec<String>,
}

/** One configured cluster node and its latest health snapshot, as a row of `system.nodes`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemNode {
    pub shard_id: String,
    pub node_id: String,
    pub role: String,
    pub address: String,
    pub is_local: bool,
    pub is_alive: bool,
    pub is_readonly: bool,
    pub weight: u32,
    pub max_disk_usage_percent: u8,
    pub free_bytes: u64,
    pub total_bytes: u64,
    pub used_percent: u8,
    pub server_version: String,
    pub consecutive_failures: u32,
    pub last_checked_at: Option<u64>,
    pub last_error: String,
    pub epoch: u64,
    pub applied_lsn: u64,
    pub lag_ms: u64,
    pub replication_state: String,
    pub metastore_role: String,
    pub catalog_version: u64,
    pub protocol_version: u32,
    pub min_cluster_version: String,
    pub max_cluster_version: String,
    pub is_draining: bool,
}

/** One live Raft metastore consensus row exposed by `system.metastore`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemMetastore {
    pub node_id: String,
    pub raft_id: u64,
    pub role: String,
    pub leader_id: String,
    pub current_term: u64,
    pub last_log_index: u64,
    pub committed_index: u64,
    pub applied_catalog_version: u64,
    pub committed_catalog_version: u64,
    pub topology_version: u64,
    pub voters_count: u64,
    pub learners_count: u64,
    pub quorum_healthy: bool,
    pub cluster_version: String,
    pub upgrade_state: String,
    pub target_cluster_version: String,
    pub mixed_versions: bool,
}

/** One live replication stream row exposed by `system.replication_status`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemReplicationStatus {
    pub shard_id: String,
    pub peer_id: String,
    pub role: String,
    pub state: String,
    pub epoch: u64,
    pub head_lsn: u64,
    pub sent_lsn: u64,
    pub acked_lsn: u64,
    pub applied_lsn: u64,
    pub lag_lsn: u64,
    pub lag_ms: u64,
    pub bytes_sent: u64,
    pub last_ack_at: Option<u64>,
    pub last_error: String,
}

/** One active explicit transaction exposed by `system.transactions`. */
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SystemTransaction {
    /** Unique monotonic transaction identifier. */
    pub tx_id: u64,
    /** Authenticated user owning the transaction. */
    pub user: String,
    /** Current database of the session running the transaction. */
    pub database: String,
    /** Transaction state: `active`, `aborted`, or `committing`. */
    pub state: String,
    /** Access mode: `READ WRITE` or `READ ONLY`. */
    pub mode: String,
    /** Unix timestamp in seconds when the transaction started. */
    pub started_at: u64,
    /** Elapsed wall-clock seconds since the transaction started. */
    pub elapsed_seconds: f64,
    /** MVCC snapshot sequence number pinned by the transaction. */
    pub snapshot_lsn: u64,
    /** Number of active savepoints in the transaction. */
    pub savepoints: u64,
    /** Number of distinct tables modified by the transaction so far. */
    pub tables_modified: u64,
}

/** One persistent or temporary sequence exposed by `system.sequences`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemSequence {
    /** Owning database name; empty for session-scoped temporary sequences. */
    pub database_name: String,
    /** Sequence name. */
    pub sequence_name: String,
    /** Stable UUID identifying the sequence. */
    pub uuid: u128,
    /** `true` for a session-scoped `TEMPORARY` sequence. */
    pub is_session_scoped: bool,
    /** SQL integer type name (`Int16`, `Int32`, `Int64`, or `UInt64`). */
    pub data_type: String,
    /** Configured initial value. */
    pub start_value: i128,
    /** Minimum allowed value. */
    pub min_value: i128,
    /** Maximum allowed value. */
    pub max_value: i128,
    /** Step size per `nextval` call. */
    pub increment_by: i128,
    /** Preallocated cache block size. */
    pub cache_size: u64,
    /** Whether the sequence wraps around upon reaching a bound. */
    pub cycle: bool,
    /** Last allocated value, or `None` when not yet called. */
    pub last_value: Option<i128>,
    /** Whether `nextval` advances from `last_value` rather than returning the starting value. */
    pub is_called: bool,
    /** Name of the owning table for identity/auto-increment sequences, or empty. */
    pub owned_by_table: String,
    /** Name of the owning column for identity/auto-increment sequences, or empty. */
    pub owned_by_column: String,
    /** Canonical `CREATE [TEMPORARY] SEQUENCE ...` DDL statement. */
    pub create_statement: String,
}

/** One live or recent async insert bucket exposed by `system.async_inserts`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemAsyncInsert {
    /** Monotonic queue bucket identifier. */
    pub bucket_id: u64,
    /** Target database name. */
    pub database: String,
    /** Target table name. */
    pub table: String,
    /** Stable target table UUID. */
    pub table_id: u128,
    /** Table catalog metadata revision for this bucket. */
    pub metadata_revision: u64,
    /** Explicit bucket state: `Collecting`, `Flushing`, `Completed`, or `Failed`. */
    pub status: String,
    /** Number of coalesced `INSERT` requests in this bucket. */
    pub entries: u64,
    /** Total rows in this bucket. */
    pub rows: u64,
    /** Total memory-tracked columnar bytes in this bucket. */
    pub bytes: u64,
    /** Wall-clock UTC timestamp (milliseconds since Unix epoch) when the first entry joined. */
    pub first_update_ms: i64,
    /** Wall-clock UTC timestamp (milliseconds since Unix epoch) when the most recent entry joined. */
    pub last_update_ms: i64,
    /** Flush cause (empty while `Collecting`). */
    pub flush_trigger: String,
    /** Flush duration in milliseconds (`0` while `Collecting`). */
    pub flush_duration_ms: u64,
    /** Numeric `ErrorCode` if `Failed`, otherwise `0`. */
    pub error_code: u16,
    /** Error message if `Failed`, otherwise empty string. */
    pub error_message: String,
}

/** The engine-owned queue source read by `system.async_inserts`. */
pub trait AsyncInsertSource: Send + Sync {
    /** Clone one consistent snapshot of live and recently finished async insert buckets. */
    fn snapshot(&self) -> Vec<SystemAsyncInsert>;
}

/** One live or recently finished online backup/restore job exposed by `system.backups`. */
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SystemBackup {
    /** Unique backup or restore job identifier. */
    pub id: String,
    /** Operation kind: `"BACKUP"` or `"RESTORE"`. */
    pub operation: String,
    /** Explicit lifecycle state: `"queued"`, `"running"`, `"cancelling"`, `"completed"`, `"cancelled"`, or `"failed"`. */
    pub status: String,
    /** Human-readable scope description (e.g. `"TABLE default.t"`, `"DATABASE db"`, `"ALL"`). */
    pub target_scope: String,
    /** Redacted destination string without inline credentials. */
    pub destination: String,
    /** Wall-clock UTC start timestamp in milliseconds since Unix epoch. */
    pub started_at_ms: i64,
    /** Wall-clock UTC completion timestamp in milliseconds, or `None` while active. */
    pub finished_at_ms: Option<i64>,
    /** Total number of planned files. */
    pub files_total: u64,
    /** Number of files physically copied or transferred. */
    pub files_copied: u64,
    /** Number of files reused from a base backup via hardlink or reference. */
    pub files_reused: u64,
    /** Total planned payload size in bytes. */
    pub bytes_total: u64,
    /** Number of bytes written or transferred so far. */
    pub bytes_written: u64,
    /** Bytes currently held by active table snapshot pins (`0` when completed). */
    pub pinned_bytes: u64,
    /** Completion progress percentage in `0.0..=100.0`. */
    pub progress_pct: f64,
    /** Redacted base backup location for incremental backups, or `None`. */
    pub base_backup: Option<String>,
    /** Numeric `ErrorCode` if failed or cancelled, otherwise `0`. */
    pub error_code: u16,
    /** Error message if failed or cancelled, otherwise empty string. */
    pub error_message: String,
    /** Authenticated user that started the job. */
    pub user_name: String,
    /** `true` for coordinator-level cluster jobs, `false` for single-node jobs. */
    pub is_cluster: bool,
}

/** The engine-owned registry read by `system.backups`. */
pub trait BackupSource: Send + Sync {
    /** Clone one consistent snapshot of active and recently finished backup/restore jobs. */
    fn snapshot(&self) -> Vec<SystemBackup>;
}

/** One materialized view refresh record exposed through `system.materialized_view_refreshes`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemMvRefresh {
    pub database: String,
    pub view: String,
    pub uuid: u128,
    pub status: String,
    pub mode: String,
    pub refresh_period_ms: u64,
    pub last_refresh_time: Option<i64>,
    pub last_refresh_duration_ms: u64,
    pub last_success_time: Option<i64>,
    pub next_refresh_time: Option<i64>,
    pub refresh_count: u64,
    pub retry_count: u64,
    pub written_rows: u64,
    pub exception: String,
}

/** The engine-owned registry read by `system.materialized_view_refreshes`. */
pub trait MvRefreshSource: Send + Sync {
    /** Clone one consistent snapshot of refresh state across materialized views in `catalog`. */
    fn snapshot(&self, catalog: &dyn Catalog) -> Vec<SystemMvRefresh>;
}

/** One persistent or session-scoped trigger exposed by `system.triggers`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemTrigger {
    pub database_name: String,
    pub trigger_name: String,
    pub uuid: u128,
    pub table_name: String,
    pub table_uuid: u128,
    pub timing: String,
    pub events: String,
    pub level: String,
    pub enabled: bool,
    pub is_session_scoped: bool,
    pub create_statement: String,
}

/** One persistent stored procedure exposed by `system.procedures`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemProcedure {
    pub database_name: String,
    pub procedure_name: String,
    pub uuid: u128,
    pub parameters: String,
    pub parameter_count: u32,
    pub create_statement: String,
}

/** The engine-owned registry read by `system.transactions` without a storage dependency. */
pub trait TransactionSource: Send + Sync {
    /** Clone one consistent snapshot of all currently open explicit transactions. */
    fn snapshot(&self) -> Vec<SystemTransaction>;
}

/** The server-owned replication status source read by `system.replication_status`. */
pub trait ReplicationSource: Send + Sync {
    /** Clone one consistent snapshot of all live replication streams. */
    fn snapshot(&self) -> Vec<SystemReplicationStatus>;
}

/** One row of `system.distributed_transactions` describing an active cluster 2PC transaction. */
#[derive(Debug, Clone)]
pub struct SystemDistributedTransaction {
    pub gtx_id: String,
    pub coordinator_node: String,
    pub state: String,
    pub mode: String,
    pub started_at: u64,
    pub elapsed_seconds: f64,
    pub participants: Vec<String>,
    pub dirty_participants: Vec<String>,
    pub savepoints: u64,
}

/** The server-owned distributed transaction source read by `system.distributed_transactions`. */
pub trait DistributedTransactionSource: Send + Sync {
    /** Clone one consistent snapshot of active distributed 2PC transactions on this coordinator. */
    fn snapshot(&self) -> Vec<SystemDistributedTransaction>;
}

/** The server-owned Raft metastore source read by `system.metastore`. */
pub trait MetastoreSource: Send + Sync {
    /** Clone one consistent snapshot of embedded Raft metastore consensus rows. */
    fn snapshot(&self) -> Vec<SystemMetastore>;
}

/** The server-owned cluster topology/health source read by `system.nodes`. */
pub trait NodeSource: Send + Sync {
    /** Clone one consistent snapshot of all configured cluster nodes and replicas. */
    fn snapshot(&self) -> Vec<SystemNode>;
}

/** The server-owned registry that `system.client_connections` reads without a storage dependency. */
pub trait ConnectionSource: Send + Sync {
    /** Clone one consistent snapshot of the currently open client connections. */
    fn snapshot(&self) -> Vec<SystemConnection>;
}

/** One user account row exposed by `system.users` (never contains password hashes). */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemUser {
    /** User account name. */
    pub user_name: String,
    /** Whether the user holds unrestricted `ADMIN` status. */
    pub is_admin: bool,
    /** Whether the user account is enabled. */
    pub is_enabled: bool,
    /** Optional UTC expiration timestamp in milliseconds since Unix epoch. */
    pub valid_until_ms: Option<i64>,
    /** Verifier type: `"argon2id"` or `"none"`. */
    pub auth_type: String,
}

/** One role row exposed by `system.roles`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemRole {
    /** Role name. */
    pub role_name: String,
}

/** One role assignment row exposed by `system.role_grants`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemRoleGrant {
    /** Receiving user or role name. */
    pub grantee_name: String,
    /** Receiving entity kind: `"user"` or `"role"`. */
    pub grantee_kind: String,
    /** Granted role name. */
    pub role_name: String,
    /** Whether the grantee holds `WITH ADMIN OPTION`. */
    pub with_admin_option: bool,
}

/** One privilege grant row exposed by `system.grants`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemGrant {
    /** Receiving user or role name. */
    pub grantee_name: String,
    /** Receiving entity kind: `"user"` or `"role"`. */
    pub grantee_kind: String,
    /** Canonical uppercase privilege name (e.g. `"SELECT"`, `"ALTER"`, `"ACCESS"`). */
    pub privilege: String,
    /** Object namespace: `"TABLE"`, `"DICTIONARY"`, or `"PROCEDURE"`. */
    pub object_kind: String,
    /** Target database name, or `"*"` for a global wildcard grant. */
    pub database_name: String,
    /** Target object name, or `"*"` for a database-wide or global wildcard grant. */
    pub object_name: String,
    /** Whether the grantee holds `WITH GRANT OPTION`. */
    pub with_grant_option: bool,
}

/** One row-level security policy row exposed by `system.row_policies`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemRowPolicy {
    /** Policy name unique within `(database, table)`. */
    pub name: String,
    /** Target database name. */
    pub database: String,
    /** Target base table name. */
    pub table: String,
    /** Policy combination mode: `"PERMISSIVE"` or `"RESTRICTIVE"`. */
    pub mode: String,
    /** Operation scope: `"ALL"`, `"SELECT"`, `"INSERT"`, `"UPDATE"`, or `"DELETE"`. */
    pub command: String,
    /** Canonical SQL text of the `USING` predicate, if present. */
    pub using_expression: Option<String>,
    /** Canonical SQL text of the `WITH CHECK` predicate, if present. */
    pub with_check_expression: Option<String>,
    /** Whether the policy targets `ALL` users and roles (minus `apply_to_except`). */
    pub apply_to_all: bool,
    /** Explicitly targeted user and role names when `apply_to_all` is `false`. */
    pub apply_to_list: Vec<String>,
    /** User and role names excluded via `EXCEPT`. */
    pub apply_to_except: Vec<String>,
}

/** One settings profile row exposed by `system.settings_profiles`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemSettingsProfile {
    /** Settings profile name. */
    pub name: String,
    /** Canonical summary of setting defaults and `MIN`/`MAX`/`READONLY`/`WRITABLE` rules. */
    pub settings: String,
    /** Ordered parent settings profile names from `INHERIT`. */
    pub inherit: Vec<String>,
    /** Whether the profile targets `ALL` users and roles (minus `apply_to_except`). */
    pub apply_to_all: bool,
    /** Explicitly targeted user and role names when `apply_to_all` is `false`. */
    pub apply_to_list: Vec<String>,
    /** User and role names excluded via `EXCEPT`. */
    pub apply_to_except: Vec<String>,
}

/** One resource quota definition row exposed by `system.quotas`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemQuota {
    /** Resource quota name. */
    pub name: String,
    /** Quota accounting key type: `"NONE"`, `"USER_NAME"`, or `"CLIENT_KEY"`. */
    pub key_type: String,
    /** Canonical summary of configured time intervals and resource limits. */
    pub intervals: String,
    /** Whether the quota targets `ALL` users and roles (minus `apply_to_except`). */
    pub apply_to_all: bool,
    /** Explicitly targeted user and role names when `apply_to_all` is `false`. */
    pub apply_to_list: Vec<String>,
    /** User and role names excluded via `EXCEPT`. */
    pub apply_to_except: Vec<String>,
}

/** One active resource quota interval usage row exposed by `system.quota_usage`. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemQuotaUsage {
    /** Name of the active resource quota. */
    pub quota_name: String,
    /** Resolved accounting bucket key (`""` for `KEYED BY NONE`). */
    pub quota_key: String,
    /** UTC start timestamp of the active interval in milliseconds since Unix epoch. */
    pub start_time_ms: i64,
    /** UTC end timestamp of the active interval in milliseconds since Unix epoch. */
    pub end_time_ms: i64,
    /** Configured interval duration in seconds. */
    pub duration_seconds: u64,
    /** Executed queries counted in the active interval. */
    pub queries: u64,
    /** Configured query limit for the interval, or `None` when unlimited. */
    pub max_queries: Option<u64>,
    /** Failed queries counted in the active interval. */
    pub errors: u64,
    /** Configured error limit for the interval, or `None` when unlimited. */
    pub max_errors: Option<u64>,
    /** Result rows emitted in the active interval. */
    pub result_rows: u64,
    /** Configured result-row limit for the interval, or `None` when unlimited. */
    pub max_result_rows: Option<u64>,
    /** Physical source rows read in the active interval. */
    pub read_rows: u64,
    /** Configured read-row limit for the interval, or `None` when unlimited. */
    pub max_read_rows: Option<u64>,
    /** Accumulated query execution time in milliseconds in the active interval. */
    pub execution_time_ms: u64,
    /** Configured execution-time limit in milliseconds, or `None` when unlimited. */
    pub max_execution_time_ms: Option<u64>,
}

/**
 * Engine-neutral RBAC data source backing `system.users`, `system.roles`,
 * `system.role_grants`, `system.grants`, `system.row_policies`,
 * `system.settings_profiles`, `system.quotas`, and `system.quota_usage`.
 *
 * When `scoped_user` is `Some(user)`, implementations MUST return only rows visible to
 * that unprivileged user (their own user row, roles granted directly or transitively to
 * them, role grants for them and their granted roles, privilege grants held by them or
 * their granted roles, and row policies, settings profiles, quotas, and active quota
 * usage applicable to them). When `scoped_user` is `None`, all rows are returned.
 */
pub trait AccessSource: Send + Sync {
    /** Return visible user rows in deterministic order. */
    fn users(&self, scoped_user: Option<&str>) -> Vec<SystemUser>;
    /** Return visible role rows in deterministic order. */
    fn roles(&self, scoped_user: Option<&str>) -> Vec<SystemRole>;
    /** Return visible role membership rows in deterministic order. */
    fn role_grants(&self, scoped_user: Option<&str>) -> Vec<SystemRoleGrant>;
    /** Return visible object/server privilege grant rows in deterministic order. */
    fn grants(&self, scoped_user: Option<&str>) -> Vec<SystemGrant>;
    /** Return visible row-level security policies in deterministic order. */
    fn row_policies(&self, _scoped_user: Option<&str>) -> Vec<SystemRowPolicy> {
        Vec::new()
    }
    /** Return visible settings profiles (plus inherited parents when scoped) in deterministic order. */
    fn settings_profiles(&self, _scoped_user: Option<&str>) -> Vec<SystemSettingsProfile> {
        Vec::new()
    }
    /** Return visible resource quota definitions in deterministic order. */
    fn quotas(&self, _scoped_user: Option<&str>) -> Vec<SystemQuota> {
        Vec::new()
    }
    /**
     * Return visible live resource quota usage rows in deterministic order.
     *
     * `client_quota_key` is used when `scoped_user` is `Some(user)` to match `CLIENT_KEY`
     * quotas (falling back to `user` when `client_quota_key` is empty).
     */
    fn quota_usage(
        &self,
        _scoped_user: Option<&str>,
        _client_quota_key: &str,
    ) -> Vec<SystemQuotaUsage> {
        Vec::new()
    }
}

/**
 * What the system tables read of the connection: its schema and namespaces, what
 * the engines of its tables report, its disks, and the client connections of its server.
 * One context serves one statement, over that statement's snapshot.
 *
 * `'c` is the life of the statement's schema, which the objects a scan lists borrow.
 *
 * Each method is asked only for what a query shows: the tables call the storage methods
 * per table they list, after the filter on `database_name` and `table_name` has narrowed the
 * list, and only when a column that needs the answer is read.
 */
pub trait SystemContext<'c> {
    /**
     * The schema of every namespace; [`Catalog::namespaces`] names them. It lives as long
     * as the statement (`'c`), so a scan keeps the objects it lists across pulls.
     */
    fn catalog(&self) -> &'c dyn Catalog;

    /** The open client connections of the server; none for an embedded connection. */
    fn connections(&self) -> Vec<SystemConnection>;

    /** The configured cluster nodes and replicas; empty for standalone or embedded servers. */
    fn nodes(&self) -> Vec<SystemNode> {
        Vec::new()
    }

    /** Live replication streams; empty for standalone or embedded servers. */
    fn replication_status(&self) -> Vec<SystemReplicationStatus> {
        Vec::new()
    }

    /** Embedded Raft metastore consensus status; empty for standalone or embedded servers. */
    fn metastore(&self) -> Vec<SystemMetastore> {
        Vec::new()
    }

    /** Active explicit transactions on this database instance. */
    fn transactions(&self) -> Vec<SystemTransaction> {
        Vec::new()
    }

    /** Active distributed 2PC transactions coordinated by this server. */
    fn distributed_transactions(&self) -> Vec<SystemDistributedTransaction> {
        Vec::new()
    }

    /** Persistent and session-scoped sequences visible in the statement snapshot. */
    fn sequences(&self) -> Result<Vec<SystemSequence>> {
        Ok(Vec::new())
    }

    /** Persistent and session-scoped SQL triggers visible in the statement snapshot. */
    fn triggers(&self) -> Result<Vec<SystemTrigger>> {
        Ok(Vec::new())
    }

    /** Persistent SQL stored procedures visible in the statement snapshot. */
    fn procedures(&self) -> Result<Vec<SystemProcedure>> {
        Ok(Vec::new())
    }

    /** Refresh status records for materialized views (`system.materialized_view_refreshes`). */
    fn mv_refreshes(&self) -> Vec<SystemMvRefresh> {
        Vec::new()
    }

    /** Live and recently finished async insert buckets (`system.async_inserts`). */
    fn async_inserts(&self) -> Vec<SystemAsyncInsert> {
        Vec::new()
    }

    /** Active and recently finished online backup/restore jobs (`system.backups`). */
    fn backups(&self) -> Vec<SystemBackup> {
        Vec::new()
    }

    /** User accounts visible to the current session (`system.users`). */
    fn users(&self) -> Vec<SystemUser> {
        Vec::new()
    }

    /** Roles visible to the current session (`system.roles`). */
    fn roles(&self) -> Vec<SystemRole> {
        Vec::new()
    }

    /** Role memberships visible to the current session (`system.role_grants`). */
    fn role_grants(&self) -> Vec<SystemRoleGrant> {
        Vec::new()
    }

    /** Object and server privilege grants visible to the current session (`system.grants`). */
    fn grants(&self) -> Vec<SystemGrant> {
        Vec::new()
    }

    /** Row-level security policies visible to the current session (`system.row_policies`). */
    fn row_policies(&self) -> Vec<SystemRowPolicy> {
        Vec::new()
    }

    /** Settings profiles visible to the current session (`system.settings_profiles`). */
    fn settings_profiles(&self) -> Vec<SystemSettingsProfile> {
        Vec::new()
    }

    /** Resource quota definitions visible to the current session (`system.quotas`). */
    fn quotas(&self) -> Vec<SystemQuota> {
        Vec::new()
    }

    /** Live resource quota usage rows visible to the current session (`system.quota_usage`). */
    fn quota_usage(&self) -> Vec<SystemQuotaUsage> {
        Vec::new()
    }

    /** The queries running in this process at the moment the scan opens. */
    fn processes(&self) -> Vec<SystemProcess>;

    /** The process-local error counters and latest details, ordered by code and origin. */
    fn errors(&self, names: Option<&[Vec<u8>]>) -> Vec<SystemError>;

    /**
     * The configured disks and their current capacity; none for an in-memory connection.
     *
     * # Errors
     *
     * `IO_ERROR` when the operating system cannot inspect a disk's file system.
     */
    fn disks(&self) -> Result<Vec<SystemDisk>>;

    /** Live local block cache and remote object-storage metrics (`system.storage_cache`). */
    fn storage_caches(&self) -> Result<Vec<SystemStorageCache>> {
        Ok(Vec::new())
    }

    /** External S3 and Cloudflare R2 connections declared under `<connections>` (`system.storage_connections`). */
    fn storage_connections(&self) -> Vec<SystemStorageConnection> {
        Vec::new()
    }

    /** Configured storage policies; the default policy when no registry overrides it. */
    fn storage_policies(&self) -> Result<Vec<SystemStoragePolicy>> {
        Ok(vec![SystemStoragePolicy {
            name: "default".to_string(),
            volume: "default".to_string(),
            disks: Vec::new(),
        }])
    }

    /**
     * The settings the engine of `table` records in every table's storage clause when the
     * `CREATE TABLE` does not give them (`index_step = 8192` of ColumnStore), for
     * `SHOW CREATE` and `engine_clause`.
     *
     * # Errors
     *
     * `UNKNOWN_STORAGE` when the table names an engine the connection does not have.
     */
    fn recorded_settings(&self, db: DatabaseId, table: &TableDef) -> Result<Vec<Setting>>;

    /**
     * The rows and bytes of `table` of namespace `db`.
     *
     * # Errors
     *
     * The errors of opening the table and of the engine's read.
     */
    fn totals(&self, db: DatabaseId, table: &TableDef) -> Result<Totals>;

    /**
     * The parts of `table` of namespace `db` now on disk, the active ones and those replaced
     * and not yet removed ([`SystemPart::active`] tells which), in block order; `None` for an
     * engine that does not keep its rows in parts.
     *
     * # Errors
     *
     * The errors of opening the table and of the engine's read.
     */
    fn parts(&self, db: DatabaseId, table: &TableDef) -> Result<Option<Vec<SystemPart>>>;

    /**
     * The sizes of the files of the part named `part` of `table`, one of the parts
     * [`parts`](SystemContext::parts) returned; `None` for an engine without parts.
     *
     * # Errors
     *
     * The errors of reading the part's metadata (`IO_ERROR`, `CHECKSUM_DOESNT_MATCH`,
     * `FORMAT_ERROR`).
     */
    fn part_sizes(&self, db: DatabaseId, table: &TableDef, part: &str)
    -> Result<Option<PartSizes>>;

    /**
     * The commands of the mutations `table` of namespace `db` remembers, by number; none for an
     * engine that applies its mutations before the statement returns.
     *
     * # Errors
     *
     * The errors of opening the table and of the engine's read.
     */
    fn mutations(&self, db: DatabaseId, table: &TableDef) -> Result<Vec<SystemMutation>>;

    fn on_read_counts(&self, _db: DatabaseId, _table: &TableDef) -> Result<OnReadCounts> {
        Ok(OnReadCounts::default())
    }

    /**
     * The names and types of the columns of `view` of namespace `db`, as a query of the
     * view returns them.
     *
     * # Errors
     *
     * The errors of compiling the view's `SELECT` (a view whose tables were dropped).
     */
    fn view_columns(&self, db: DatabaseId, view: &ViewDef) -> Result<Vec<(String, DataType)>>;
}
