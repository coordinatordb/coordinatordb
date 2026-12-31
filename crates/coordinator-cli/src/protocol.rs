/*!
 * The wire protocol between `coordinatordb client` and `coordinatordb serve`.
 *
 * Every message in both directions is one frame: a 4-byte big-endian payload
 * length, then the payload. [`MAX_FRAME`] is the default ceiling; a server advertises
 * its configured ceiling in HELLO and both peers use it after that exchange.
 *
 * A request payload starts with a kind byte:
 *
 * * [`REQUEST_HELLO`] - a 4-byte big-endian protocol version, length-prefixed client
 *   version and client name, client process metadata, length-prefixed user and password,
 *   then the selected database in UTF-8. It authenticates and opens the session.
 * * [`REQUEST_QUERY`] / [`REQUEST_QUERY_SETTINGS`] - one SQL statement, with
 *   optional typed request-level settings. Multi-statements are rejected.
 * * [`REQUEST_INSERT`] - an INSERT prefix and format; data follows in bounded
 *   [`REQUEST_INSERT_DATA`] frames and ends with [`REQUEST_INSERT_END`].
 * * [`REQUEST_IMPORT`] - an opaque upload identifier; the current native session creates
 *   a table from that Playground file and returns its collision-free name.
 * * [`REQUEST_COMPLETE`] - a 4-byte big-endian cursor offset in bytes, then the text
 *   of the statement being typed in UTF-8. The server completes the word that ends
 *   at the cursor (see `complete`).
 * * [`REQUEST_HISTORY_LOAD`] - a 4-byte big-endian limit; the server returns the
 *   authenticated user's newest entries from `system.client_history`, oldest first.
 * * [`REQUEST_HISTORY_APPEND`] - a 4-byte big-endian entry count followed by
 *   length-prefixed UTF-8 commands; the server appends them to `system.client_history`.
 *
 * A response payload is one status byte, then the body. After [`STATUS_OK`]:
 *
 * * for a hello - the server's 4-byte big-endian protocol version, its 4-byte maximum
 *   frame size, a 2-byte big-endian length and the server version in UTF-8, then the
 *   name of the selected database in UTF-8;
 * * for a query - the result set (see [`result_response_with_limit`]): the name and
 *   the type of each column, then length-prefixed rows encoded as RowBinary, so the
 *   client receives typed values and renders them by their types itself (see `render`);
 * * for a completion - a 4-byte big-endian byte offset where the replaced word
 *   starts, then the candidates in UTF-8 separated by `\n` (none is an empty list).
 *
 * After [`STATUS_ERROR`], for any request, the body is the error (see
 * [`error_response_with_limit`]): its permanent code as a 2-byte big-endian number,
 * then its full text in UTF-8,
 * `CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: ...`.
 * A program branches on the number; the client prints the text as it is.
 *
 * A session starts with a hello, as in PostgreSQL and the engine: the client
 * names the protocol version it speaks and the server answers with its own, so
 * either side can refuse a peer it does not understand before any SQL is sent. The
 * server answers any other first request, or a hello with another
 * [`PROTOCOL_VERSION`], with an error and closes the connection. After the hello
 * the client sends one request and waits for its response before sending the next.
 *
 * # Examples
 *
 * ```text
 * request:  02 00 00 00 0B ... "alice" 00 06 "secret" "default"
 * response: 00 00 00 00 0B 01 00 00 00 00 05 "0.1.0" "default"
 *
 * request:  00 00 00 0A  00 "SELECT 1;"
 * response: 00 00 00 0C  00 01 01 "1" 05 "UInt8" 01 01
 *
 * request:  00 00 00 10  00 "SELECT * FROM t"
 * response: 00 00 00 4B  01 03 EA "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table t"
 *
 * request:  00 00 00 15  01 00 00 00 10 "SELECT * FROM us"
 * response: 00 00 00 0A  00 00 00 00 0E "users"
 * ```
 */

mod backup;
mod dag;
mod dtx;
mod replication;
mod results;
mod search;
mod session;
mod wire;

#[cfg(test)]
mod tests;

pub use backup::{
    backup_shard_response, decode_backup_shard_response, decode_kill_backup_response,
    decode_restore_shard_response, kill_backup_response, restore_shard_response,
    write_backup_shard_with_limit, write_kill_backup_with_limit, write_restore_shard_with_limit,
};
pub use dag::{
    decode_table_stats, table_stats_response, write_dag_stage_scatter_with_limit,
    write_dag_stage_stream_with_limit, write_shuffle_abort_with_limit,
    write_shuffle_eof_with_limit, write_shuffle_prepare_with_limit, write_shuffle_push_with_limit,
    write_table_stats_with_limit,
};
pub use dtx::{
    decode_tx_prepare_response, tx_prepare_response, write_tx_abort_with_limit,
    write_tx_begin_with_limit, write_tx_commit_with_limit, write_tx_insert_with_limit,
    write_tx_prepare_with_limit, write_tx_query_stream_with_limit, write_tx_query_with_limit,
    write_tx_savepoint_with_limit,
};
pub use replication::{
    ReplHandshakeReply, decode_remote_blob_ref, decode_repl_ack, decode_repl_handshake_response,
    encode_remote_blob_ref, repl_ack_response, repl_handshake_response, write_repl_blob_ref,
    write_repl_bootstrap_begin, write_repl_bootstrap_end, write_repl_bootstrap_file,
    write_repl_chunk, write_repl_commit, write_repl_entry, write_repl_handshake,
};
pub use results::{
    ResultSet, Rows, decode_result, decode_stream_batch, decode_stream_block, decode_stream_header,
    emit_stream_block_frames, result_response_with_limit, stream_end_response,
    stream_header_response,
};
#[cfg(test)]
pub use results::{emit_stream_batch_frames, result_response};
pub use search::{
    decode_search_scatter_branch_header, decode_search_scatter_open,
    decode_search_term_stats_response, search_scatter_branch_header_response,
    search_scatter_open_response, search_term_stats_response, write_fetch_by_locator_with_limit,
    write_search_release_snapshot_with_limit, write_search_scatter_with_limit,
    write_search_term_stats_with_limit,
};
pub use session::{
    NodeStatusPayload, completion_response_with_limit, decode_completion, decode_hello,
    decode_history, decode_node_status, hello_response_negotiated, history_append_response,
    history_response_with_limit, negotiate_protocol, node_status_response,
    write_completion_request_with_limit, write_hello_v23_with_flags, write_hello_with_flags,
    write_hello_with_metadata, write_history_append_with_limit, write_history_load_with_limit,
    write_import_with_limit, write_insert_data, write_insert_end, write_insert_with_limit,
    write_node_status, write_query_settings_with_limit, write_query_stream_settings_with_limit,
    write_query_stream_with_limit, write_query_with_limit, write_shard_insert_with_limit,
    write_shard_query_stream_with_limit, write_shard_query_with_limit,
};
#[cfg(test)]
pub use session::{
    completion_response, hello_response, write_completion_request, write_deallocate_with_limit,
    write_execute_with_limit, write_prepare_with_limit, write_query, write_query_params_with_limit,
};
pub(crate) use wire::{binary_size, message_size};
pub use wire::{
    decode_error, error_response_with_limit, ok_empty_response, read_frame, read_frame_with_limit,
    read_frame_with_limit_async, write_frame_with_limit_async,
};
#[cfg(test)]
pub use wire::{error_response, write_frame};

use coordinator::{ClusterVersion, Error, ErrorCode, QueryParams, WireCapabilities};
use coordinator_cluster::{
    DagStageScatterRequest, DagStageStreamRequest, FetchByLocatorRequest, SearchScatterRequest,
    SearchTermStatsRequest, ShardBackupRequest, ShardRestoreRequest, ShufflePrepareRequest,
    TxSavepointOp,
};

/** The default largest payload a frame may carry: 16 MiB. */
pub const MAX_FRAME: usize = 16 * 1024 * 1024;
/** The smallest configurable frame capacity, leaving room for control responses. */
pub const MIN_FRAME: usize = 1024;

/**
 * Oldest native wire protocol version this build accepts during rolling upgrades.
 *
 * Version 23 is the CoordinatorDB 0.1.49 protocol (with end-user
 * [`coordinator::ExecutionIdentity`] propagation on inter-node shard RPCs). Accepting
 * `[MIN_PROTOCOL_VERSION..=PROTOCOL_VERSION]` lets existing 0.1.49 clients and cluster
 * peers interoperate cleanly with 0.1.50+ nodes during zero-downtime rolling upgrades.
 */
pub const MIN_PROTOCOL_VERSION: u32 = 23;

/**
 * Newest native wire protocol version this build speaks.
 *
 * Version 24 adds bidirectional protocol-range negotiation (`min_protocol`, `capabilities`
 * bitmask, extensible TLV trailers) and `cluster_version` advertisement in HELLO, plus
 * [`NODE_STATUS_FLAG_DRAINING`] and cluster-version metadata in `REQUEST_NODE_STATUS`.
 * Peers outside `[MIN_PROTOCOL_VERSION..=PROTOCOL_VERSION]` receive
 * [`ErrorCode::IncompatibleProtocolVersion`].
 *
 * Keep the error response layout (see [`error_response`]) in every later version so
 * mismatched peers can always decode and display the refusal.
 */
pub const PROTOCOL_VERSION: u32 = 24;

/** Maximum allowed byte length of one full-text query string in `REQUEST_SEARCH_TERM_STATS`. */
pub const MAX_SEARCH_PROBE_QUERY_BYTES: usize = 64 * 1024;

/** HELLO session flag: execute all statements locally only (never forward to `<cluster>`). */
pub const HELLO_FLAG_LOCAL_ONLY: u8 = 0x01;
/** HELLO session flag: open a per-shard primary->replica replication stream. */
pub const HELLO_FLAG_REPLICATION: u8 = 0x02;
/** HELLO session flag: open an async Raft metastore RPC session (bypasses SQL worker pool). */
pub const HELLO_FLAG_METASTORE: u8 = 0x04;
/** HELLO session flag: payload carries v24+ range negotiation (`min_protocol`, `capabilities`, TLV). */
pub const HELLO_FLAG_CAPABILITIES: u8 = 0x08;

/** Request kind: run SQL; the rest of the payload is the SQL text. */
pub const REQUEST_QUERY: u8 = 0;

/**
 * Request kind: complete the word at the cursor; the rest of the payload is a 4-byte
 * big-endian cursor offset and the statement text.
 */
pub const REQUEST_COMPLETE: u8 = 1;

/**
 * Request kind: authenticate and open the session; the payload carries the protocol
 * version, client metadata, length-prefixed credentials, and the trailing database name.
 */
pub const REQUEST_HELLO: u8 = 2;

/** Request kind: run one statement with typed request-level query settings. */
pub const REQUEST_QUERY_SETTINGS: u8 = 3;
pub const REQUEST_INSERT: u8 = 4;
pub const REQUEST_INSERT_DATA: u8 = 5;
pub const REQUEST_INSERT_END: u8 = 6;
/** Request kind: import a previously uploaded Playground file in this native session. */
pub const REQUEST_IMPORT: u8 = 7;
/** Request kind: load the authenticated user's persisted history from `system.client_history`. */
pub const REQUEST_HISTORY_LOAD: u8 = 8;
/** Request kind: append commands to `system.client_history` for the authenticated user. */
pub const REQUEST_HISTORY_APPEND: u8 = 9;
/** Request kind: query this server's local filesystem free/total disk bytes (node health probe). */
pub const REQUEST_NODE_STATUS: u8 = 10;
/** Request kind: replication stream handshake between primary and replica. */
pub const REQUEST_REPL_HANDSHAKE: u8 = 11;
/** Request kind: send one replication log entry header/payload (inline or followed by chunks). */
pub const REQUEST_REPL_ENTRY: u8 = 12;
/** Request kind: stream one file chunk for an in-flight replicated `ColumnStore` part. */
pub const REQUEST_REPL_CHUNK: u8 = 13;
/** Request kind: commit a multi-chunk replicated entry after streaming its files. */
pub const REQUEST_REPL_COMMIT: u8 = 14;
/** Request kind: begin an online snapshot bootstrap with serialized user catalog DDL. */
pub const REQUEST_REPL_BOOTSTRAP_BEGIN: u8 = 15;
/** Request kind: stream one file chunk during online snapshot bootstrap. */
pub const REQUEST_REPL_BOOTSTRAP_FILE: u8 = 16;
/** Request kind: finalize online snapshot bootstrap and persist `applied_lsn`. */
pub const REQUEST_REPL_BOOTSTRAP_END: u8 = 17;
/** Request kind: run SQL and stream typed result batches as multiple frames. */
pub const REQUEST_QUERY_STREAM: u8 = 18;
/** Request kind: run SQL with request-level settings and stream typed result batches. */
pub const REQUEST_QUERY_STREAM_SETTINGS: u8 = 19;
/** Request kind: run SQL with typed positional/named bind parameters and optional settings. */
pub const REQUEST_QUERY_PARAMS: u8 = 20;
/** Request kind: prepare a named statement in the current native session. */
pub const REQUEST_PREPARE: u8 = 21;
/** Request kind: execute a previously prepared statement with typed bind parameters. */
pub const REQUEST_EXECUTE: u8 = 22;
/** Request kind: deallocate one named prepared statement or all prepared statements. */
pub const REQUEST_DEALLOCATE: u8 = 23;
/** Request kind: fetch metadata-only local row/byte totals for one table. */
pub const REQUEST_TABLE_STATS: u8 = 24;
/** Request kind: prepare bounded/spillable shuffle inboxes on a worker node. */
pub const REQUEST_SHUFFLE_PREPARE: u8 = 25;
/** Request kind: push one compressed columnar wire block into a worker's shuffle inbox. */
pub const REQUEST_SHUFFLE_PUSH: u8 = 27;
/** Request kind: mark clean EOF from one sender on a worker's shuffle inbox. */
pub const REQUEST_SHUFFLE_EOF: u8 = 28;
/** Request kind: abort and release one in-flight shuffle exchange on a worker node. */
pub const REQUEST_SHUFFLE_ABORT: u8 = 30;
/** Request kind: Raft RequestVote RPC on a [`HELLO_FLAG_METASTORE`] session. */
pub const REQUEST_RAFT_VOTE: u8 = 31;
/** Request kind: Raft Pre-Vote RPC on a [`HELLO_FLAG_METASTORE`] session. */
pub const REQUEST_RAFT_PRE_VOTE: u8 = 32;
/** Request kind: Raft AppendEntries RPC on a [`HELLO_FLAG_METASTORE`] session. */
pub const REQUEST_RAFT_APPEND: u8 = 33;
/** Request kind: Raft full snapshot installation RPC on a [`HELLO_FLAG_METASTORE`] session. */
pub const REQUEST_RAFT_SNAPSHOT: u8 = 34;
/** Request kind: Raft leader-transfer RPC on a [`HELLO_FLAG_METASTORE`] session. */
pub const REQUEST_RAFT_TRANSFER_LEADER: u8 = 35;
/** Request kind: forwarded metastore client write RPC (`ProposeDdl`, `AddNode`, etc.). */
pub const REQUEST_RAFT_CLIENT_WRITE: u8 = 36;
/** Request kind: shard liveness and replication-progress heartbeat sent to the Raft leader. */
pub const REQUEST_RAFT_HEARTBEAT: u8 = 37;
/** Request kind: execute an intermediate distributed DAG stage and push blocks p2p. */
pub const REQUEST_DAG_STAGE_SCATTER: u8 = 38;
/** Request kind: execute a final distributed DAG stage and stream compressed blocks back. */
pub const REQUEST_DAG_STAGE_STREAM: u8 = 39;
/** Request kind: enlist a participant transaction context for `gtx_id` (`HELLO_FLAG_LOCAL_ONLY`). */
pub const REQUEST_TX_BEGIN: u8 = 40;
/** Request kind: execute a SQL statement inside participant transaction `gtx_id`. */
pub const REQUEST_TX_QUERY: u8 = 41;
/** Request kind: execute a streaming `SELECT` inside participant transaction `gtx_id`. */
pub const REQUEST_TX_QUERY_STREAM: u8 = 42;
/** Request kind: start a streaming formatted `INSERT` inside participant transaction `gtx_id`. */
pub const REQUEST_TX_INSERT: u8 = 43;
/** Request kind: forward `SAVEPOINT` / `ROLLBACK TO` / `RELEASE` inside participant transaction `gtx_id`. */
pub const REQUEST_TX_SAVEPOINT: u8 = 44;
/** Request kind: Phase 1 (`PREPARE`) of distributed 2PC for `gtx_id`. */
pub const REQUEST_TX_PREPARE: u8 = 45;
/** Request kind: Phase 3 (`COMMIT PREPARED`) or 1PC commit of distributed 2PC for `gtx_id`. */
pub const REQUEST_TX_COMMIT: u8 = 46;
/** Request kind: abort an active or prepared participant transaction `gtx_id`. */
pub const REQUEST_TX_ABORT: u8 = 47;
/** Request kind: attach one zero-copy shared-bucket [`RemoteBlobRef`](coordinator_files::RemoteBlobRef) for a replicated `ColumnStore` part file. */
pub const REQUEST_REPL_BLOB_REF: u8 = 48;
/** Request kind: execute a shard-local online backup into `<dest>/<subpath>` (`HELLO_FLAG_LOCAL_ONLY`). */
pub const REQUEST_BACKUP_SHARD: u8 = 49;
/** Request kind: execute a shard-local online restore from assigned subpaths (`HELLO_FLAG_LOCAL_ONLY`). */
pub const REQUEST_RESTORE_SHARD: u8 = 50;
/** Request kind: cancel an active local backup or restore job by ID (`HELLO_FLAG_LOCAL_ONLY`). */
pub const REQUEST_KILL_BACKUP: u8 = 51;
/** Request kind: collect shard-local BM25 corpus term statistics (`HELLO_FLAG_LOCAL_ONLY`). */
pub const REQUEST_SEARCH_TERM_STATS: u8 = 52;
/** Request kind: run Phase-1 distributed search candidate branches (`HELLO_FLAG_LOCAL_ONLY`). */
pub const REQUEST_SEARCH_SCATTER: u8 = 53;
/** Request kind: run Phase-2 batch payload materialization by [`RowLocator`] (`HELLO_FLAG_LOCAL_ONLY`). */
pub const REQUEST_FETCH_BY_LOCATOR: u8 = 54;
/** Request kind: idempotently release a pinned server-side search snapshot lease (`HELLO_FLAG_LOCAL_ONLY`). */
pub const REQUEST_SEARCH_RELEASE_SNAPSHOT: u8 = 55;
/** Request kind: execute one SQL statement on a shard with forwarded end-user [`ExecutionIdentity`] (`HELLO_FLAG_LOCAL_ONLY`). */
pub const REQUEST_SHARD_QUERY: u8 = 56;
/** Request kind: stream one SQL query on a shard with forwarded end-user [`ExecutionIdentity`] (`HELLO_FLAG_LOCAL_ONLY`). */
pub const REQUEST_SHARD_QUERY_STREAM: u8 = 57;
/** Request kind: begin a streaming formatted `INSERT` on a shard with forwarded end-user [`ExecutionIdentity`] (`HELLO_FLAG_LOCAL_ONLY`). */
pub const REQUEST_SHARD_INSERT: u8 = 58;

/** Response status: the request succeeded; the rest is its result. */
pub const STATUS_OK: u8 = 0;

/** Response status: the request failed; the rest is the error code and text. */
pub const STATUS_ERROR: u8 = 1;

/** Response status: column names and types header starting a streaming query response. */
pub const STATUS_STREAM_HEADER: u8 = 2;

/** Response status: one bounded batch of RowBinary rows in a streaming query response. */
#[allow(dead_code)]
pub const STATUS_STREAM_BATCH: u8 = 3;

/** Response status: clean end-of-stream marker ending a streaming query response. */
pub const STATUS_STREAM_END: u8 = 4;

/** Response status: one CRC32C-checked, LZ4/Zstd/None compressed columnar [`Block`] frame. */
pub const STATUS_STREAM_BLOCK: u8 = 5;

/** Client metadata carried by HELLO and exposed by `system.running_queries`. */
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ClientMetadata<'a> {
    pub os_user: &'a str,
    pub client_hostname: &'a str,
    pub client_agent: &'a str,
    pub client_revision: u64,
}

/** A decoded request payload. The text borrows from the payload. */
#[derive(Debug, PartialEq)]
pub enum Request<'a> {
    /** Run `sql` and return its result set. */
    Query(&'a str),
    QueryWithSettings {
        sql: &'a str,
        settings: Vec<coordinator_sql::Setting>,
    },
    /** Run `sql` and stream result batches back as framed chunks. */
    QueryStream(&'a str),
    /** Run `sql` with settings and stream result batches back as framed chunks. */
    QueryStreamWithSettings {
        sql: &'a str,
        settings: Vec<coordinator_sql::Setting>,
    },
    /** Run `sql` with bound positional/named parameters and request-level settings. */
    QueryParams {
        sql: &'a str,
        params: QueryParams,
        settings: Vec<coordinator_sql::Setting>,
    },
    /** Prepare `sql` under `name` with optional declared parameter type names. */
    Prepare {
        name: &'a str,
        param_types: Vec<&'a str>,
        sql: &'a str,
    },
    /** Execute prepared statement `name` with bound positional/named parameters. */
    Execute {
        name: &'a str,
        params: QueryParams,
    },
    /** Deallocate prepared statement `name`, or all prepared statements when `None`. */
    Deallocate {
        name: Option<&'a str>,
    },
    Insert {
        prefix: &'a str,
        format: &'a str,
        settings: Vec<coordinator_sql::Setting>,
    },
    InsertData(&'a [u8]),
    InsertEnd,
    /** Import the uploaded file identified by its opaque, user-bound token. */
    Import(&'a str),
    /**
     * Complete the word that ends at byte offset `cursor` of `text`. `cursor` is on a
     * character boundary and at most `text.len()`.
     */
    Complete {
        text: &'a str,
        cursor: usize,
    },
    /** Load up to `limit` newest history entries for this session's user. */
    HistoryLoad {
        limit: usize,
    },
    /** Append interactive commands to `system.client_history` for this session's user. */
    HistoryAppend(Vec<&'a str>),
    /** Query local filesystem free and total bytes for node placement. */
    NodeStatus,
    /** Primary->replica replication handshake. */
    ReplHandshake {
        shard_id: &'a str,
        primary_id: &'a str,
        epoch: u64,
        head_lsn: u64,
        min_lsn: u64,
    },
    /** Start (or inline-apply) one replication log entry. */
    ReplEntry {
        epoch: u64,
        lsn: u64,
        ack_durable: bool,
        has_files: bool,
        entry_bytes: &'a [u8],
    },
    /** Stream one chunk of a replicated `ColumnStore` part file. */
    ReplChunk {
        table_id: u128,
        part_name: &'a str,
        rel_path: &'a str,
        offset: u64,
        total_len: u64,
        data: &'a [u8],
    },
    /** Attach one zero-copy shared-bucket remote blob reference for a replicated part file. */
    ReplBlobRef {
        table_id: u128,
        part_name: &'a str,
        rel_path: &'a str,
        blob_ref: &'a [u8],
    },
    /** Finalize a multi-chunk replicated entry and verify its SHA-256 digest. */
    ReplCommit {
        epoch: u64,
        lsn: u64,
        ack_durable: bool,
        sha256: [u8; 32],
    },
    /** Begin online snapshot bootstrap with serialized user catalog DDL. */
    ReplBootstrapBegin {
        shard_id: &'a str,
        epoch: u64,
        snapshot_lsn: u64,
        catalog_blob: &'a [u8],
    },
    /** Stream one chunk of a bootstrap file (`kind`: 0 = ColumnStore part file, 1 = MemoryStore snapshot). */
    ReplBootstrapFile {
        kind: u8,
        table_id: u128,
        part_name: &'a str,
        rel_path: &'a str,
        offset: u64,
        total_len: u64,
        finish_part: bool,
        data: &'a [u8],
    },
    /** Finalize online snapshot bootstrap and persist `snapshot_lsn`. */
    ReplBootstrapEnd {
        epoch: u64,
        snapshot_lsn: u64,
        sha256: [u8; 32],
    },
    /** Fetch metadata-only row/byte totals for local table `db.table`. */
    TableStats {
        db: &'a str,
        table: &'a str,
    },
    /** Register shuffle input inboxes in the local `ExchangeHub`. */
    ShufflePrepare(ShufflePrepareRequest),
    /** Run an intermediate distributed DAG stage and push compressed blocks p2p. */
    DagStageScatter(DagStageScatterRequest),
    /** Push one compressed columnar wire block into `(exchange_id, input_idx)`. */
    ShufflePush {
        exchange_id: u128,
        input_idx: u16,
        wire_bytes: &'a [u8],
    },
    /** Record clean EOF from `sender_id` for `(exchange_id, input_idx)`. */
    ShuffleEof {
        exchange_id: u128,
        input_idx: u16,
        sender_id: &'a str,
    },
    /** Run a final distributed DAG stage over prepared inboxes and stream compressed blocks. */
    DagStageStream(DagStageStreamRequest),
    /** Abort and release `exchange_id` on this worker. */
    ShuffleAbort {
        exchange_id: u128,
        reason: &'a str,
    },
    /** Embedded Raft metastore RPC (`REQUEST_RAFT_*`) carrying its JSON payload. */
    MetastoreRpc {
        kind: u8,
        payload: &'a [u8],
    },
    /** Enlist a participant MVCC transaction for distributed transaction `gtx_id`. */
    TxBegin {
        gtx_id: u128,
        read_only: bool,
        current_db: &'a str,
        idle_timeout_ms: u64,
    },
    /** Execute a SQL statement inside enlisted participant transaction `gtx_id`. */
    TxQuery {
        gtx_id: u128,
        current_db: &'a str,
        sql: &'a str,
        settings: Vec<coordinator_sql::Setting>,
        identity: Option<coordinator::ExecutionIdentity>,
    },
    /** Execute a streaming `SELECT` inside enlisted participant transaction `gtx_id`. */
    TxQueryStream {
        gtx_id: u128,
        current_db: &'a str,
        sql: &'a str,
        settings: Vec<coordinator_sql::Setting>,
        identity: Option<coordinator::ExecutionIdentity>,
    },
    /** Start a streaming formatted `INSERT` inside enlisted participant transaction `gtx_id`. */
    TxInsert {
        gtx_id: u128,
        current_db: &'a str,
        prefix: &'a str,
        format: &'a str,
        settings: Vec<coordinator_sql::Setting>,
        identity: Option<coordinator::ExecutionIdentity>,
    },
    /** Forward `SAVEPOINT` / `ROLLBACK TO` / `RELEASE` inside `gtx_id`. */
    TxSavepoint {
        gtx_id: u128,
        op: TxSavepointOp,
        name: &'a str,
    },
    /** Execute Phase 1 (`PREPARE`) for `gtx_id` with bounded lock timeout. */
    TxPrepare {
        gtx_id: u128,
        timeout_ms: u64,
    },
    /** Execute Phase 3 (`COMMIT PREPARED`) or 1PC commit for `gtx_id`. */
    TxCommit {
        gtx_id: u128,
    },
    /** Abort an active or prepared participant transaction `gtx_id`. */
    TxAbort {
        gtx_id: u128,
    },
    /** Execute a shard-local online backup (`REQUEST_BACKUP_SHARD`). */
    BackupShard(Box<ShardBackupRequest>),
    /** Execute a shard-local online restore (`REQUEST_RESTORE_SHARD`). */
    RestoreShard(Box<ShardRestoreRequest>),
    /** Cancel an active local backup/restore job by ID (`REQUEST_KILL_BACKUP`). */
    KillBackup {
        backup_id: &'a str,
    },
    /** Collect shard-local BM25 corpus statistics (`REQUEST_SEARCH_TERM_STATS`). */
    SearchTermStats(Box<SearchTermStatsRequest>),
    /** Execute Phase-1 distributed search candidate branches (`REQUEST_SEARCH_SCATTER`). */
    SearchScatter(Box<SearchScatterRequest>),
    /** Materialize deferred payload columns by [`RowLocator`] (`REQUEST_FETCH_BY_LOCATOR`). */
    FetchByLocator(Box<FetchByLocatorRequest>),
    /** Idempotently release a pinned server-side search snapshot lease (`REQUEST_SEARCH_RELEASE_SNAPSHOT`). */
    SearchReleaseSnapshot {
        snapshot_token: u64,
    },
    /** Execute a shard-forwarded SQL query under optional end-user [`ExecutionIdentity`]. */
    ShardQuery {
        sql: &'a str,
        settings: Vec<coordinator_sql::Setting>,
        identity: Option<coordinator::ExecutionIdentity>,
    },
    /** Stream a shard-forwarded SQL query under optional end-user [`ExecutionIdentity`]. */
    ShardQueryStream {
        sql: &'a str,
        settings: Vec<coordinator_sql::Setting>,
        identity: Option<coordinator::ExecutionIdentity>,
    },
    /** Begin a shard-forwarded streaming `INSERT` under optional end-user [`ExecutionIdentity`]. */
    ShardInsert {
        prefix: &'a str,
        format: &'a str,
        settings: Vec<coordinator_sql::Setting>,
        identity: Option<coordinator::ExecutionIdentity>,
    },
    /**
     * Open the session: the client speaks protocol version `protocol`, `flags` carries
     * session capabilities (such as [`HELLO_FLAG_LOCAL_ONLY`]), `client_name`
     * identifies its application, `client_version` is its release (`0.1.0`), and
     * `database` selects its current database.
     */
    Hello {
        protocol: u32,
        /** Oldest protocol version accepted by the client (`== protocol` for legacy v23). */
        min_protocol: u32,
        /** Capability bitmask advertised by the client (`V23_DEFAULT` for legacy v23). */
        capabilities: WireCapabilities,
        flags: u8,
        client_version: &'a str,
        client_name: &'a str,
        os_user: &'a str,
        client_hostname: &'a str,
        client_agent: &'a str,
        client_revision: u64,
        user: &'a str,
        password: &'a str,
        database: &'a str,
    },
}

/** The body of a successful hello response. The text borrows from the payload. */
#[derive(Debug, PartialEq)]
pub struct ServerHello<'a> {
    /** The negotiated protocol version agreed upon by client and server. */
    pub protocol: u32,
    /** The largest frame payload the server accepts and sends. */
    pub max_message_size: u32,
    /** The server release (`0.1.50`). */
    pub version: &'a str,
    /** The session's selected database name, as accepted by the server. */
    pub database: &'a str,
    /** Mutually agreed wire capability bitmask (`V23_DEFAULT` for legacy v23 servers). */
    pub capabilities: WireCapabilities,
    /** Authoritative active cluster compatibility version advertised by v24+ servers. */
    pub cluster_version: Option<ClusterVersion>,
}

/**
 * Decode a request payload.
 *
 * # Errors
 *
 * An [`ErrorCode::ProtocolError`], which the server sends back as the error
 * response:
 *
 * * `empty request` - the payload has no kind byte.
 * * `unknown request kind` - the kind byte is not [`REQUEST_QUERY`],
 *   [`REQUEST_COMPLETE`], or [`REQUEST_HELLO`].
 * * `SQL must be UTF-8` - the text is not UTF-8.
 * * `invalid completion request` - the cursor offset is missing, past the end of
 *   the text, or inside a character.
 * * `invalid hello request` - the version header or version text is truncated,
 *   or the client version or database name is not UTF-8.
 *
 * # Examples
 *
 * ```text
 * decode_request(b"\x00SELECT 1")             -> Ok(Query("SELECT 1"))
 * decode_request(b"\x01\x00\x00\x00\x02sel")  -> Ok(Complete { text: "sel", cursor: 2 })
 * decode_request(b"\x02\x00\x00\x00\x06\x00\x050.1.0default")
 *     -> Ok(Hello { protocol: 6, client_version: "0.1.0", database: "default" })
 * decode_request(b"\x08")                     -> Err(PROTOCOL_ERROR "unknown request kind")
 * ```
 */
pub fn decode_request(payload: &[u8]) -> Result<Request<'_>, Error> {
    // The messages are static, so building a rejection allocates only the box.
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let Some((&kind, body)) = payload.split_first() else {
        return Err(invalid("empty request"));
    };
    let text = |bytes| std::str::from_utf8(bytes).map_err(|_| invalid("SQL must be UTF-8"));
    match kind {
        REQUEST_QUERY => Ok(Request::Query(text(body)?)),
        REQUEST_QUERY_SETTINGS => {
            let (settings, body) = session::decode_query_settings(body)?;
            Ok(Request::QueryWithSettings {
                sql: text(body)?,
                settings,
            })
        }
        REQUEST_QUERY_STREAM => Ok(Request::QueryStream(text(body)?)),
        REQUEST_QUERY_STREAM_SETTINGS => {
            let (settings, body) = session::decode_query_settings(body)?;
            Ok(Request::QueryStreamWithSettings {
                sql: text(body)?,
                settings,
            })
        }
        REQUEST_SHARD_QUERY => {
            let mut r = body;
            let identity = session::decode_optional_execution_identity(&mut r)?;
            let (settings, sql_bytes) = session::decode_query_settings(r)?;
            Ok(Request::ShardQuery {
                sql: text(sql_bytes)?,
                settings,
                identity,
            })
        }
        REQUEST_SHARD_QUERY_STREAM => {
            let mut r = body;
            let identity = session::decode_optional_execution_identity(&mut r)?;
            let (settings, sql_bytes) = session::decode_query_settings(r)?;
            Ok(Request::ShardQueryStream {
                sql: text(sql_bytes)?,
                settings,
                identity,
            })
        }
        REQUEST_QUERY_PARAMS => session::decode_query_params_request(body),
        REQUEST_PREPARE => session::decode_prepare_request(body),
        REQUEST_EXECUTE => session::decode_execute_request(body),
        REQUEST_DEALLOCATE => session::decode_deallocate_request(body),
        REQUEST_INSERT => session::decode_insert_request(body),
        REQUEST_SHARD_INSERT => session::decode_shard_insert_request(body),
        REQUEST_INSERT_DATA => Ok(Request::InsertData(body)),
        REQUEST_INSERT_END if body.is_empty() => Ok(Request::InsertEnd),
        REQUEST_INSERT_END => Err(invalid("invalid insert end request")),
        REQUEST_IMPORT => Ok(Request::Import(text(body)?)),
        REQUEST_COMPLETE => session::decode_complete_request(body),
        REQUEST_HISTORY_LOAD => {
            let Ok(limit) = <[u8; 4]>::try_from(body) else {
                return Err(invalid("invalid history request"));
            };
            Ok(Request::HistoryLoad {
                limit: u32::from_be_bytes(limit) as usize,
            })
        }
        REQUEST_HISTORY_APPEND => {
            let entries = decode_history(body).ok_or_else(|| invalid("invalid history request"))?;
            Ok(Request::HistoryAppend(entries))
        }
        REQUEST_NODE_STATUS if body.is_empty() => Ok(Request::NodeStatus),
        REQUEST_NODE_STATUS => Err(invalid("invalid node status request")),
        REQUEST_REPL_HANDSHAKE => replication::decode_repl_handshake(body),
        REQUEST_REPL_ENTRY => replication::decode_repl_entry(body),
        REQUEST_REPL_CHUNK => replication::decode_repl_chunk(body),
        REQUEST_REPL_BLOB_REF => replication::decode_repl_blob_ref(body),
        REQUEST_REPL_COMMIT => replication::decode_repl_commit(body),
        REQUEST_REPL_BOOTSTRAP_BEGIN => replication::decode_repl_bootstrap_begin(body),
        REQUEST_REPL_BOOTSTRAP_FILE => replication::decode_repl_bootstrap_file(body),
        REQUEST_REPL_BOOTSTRAP_END => replication::decode_repl_bootstrap_end(body),
        REQUEST_TABLE_STATS => dag::decode_table_stats_request(body),
        REQUEST_SHUFFLE_PREPARE => dag::decode_shuffle_prepare(body),
        REQUEST_DAG_STAGE_SCATTER => dag::decode_dag_stage_scatter(body),
        REQUEST_SHUFFLE_PUSH => dag::decode_shuffle_push(body),
        REQUEST_SHUFFLE_EOF => dag::decode_shuffle_eof(body),
        REQUEST_DAG_STAGE_STREAM => dag::decode_dag_stage_stream(body),
        REQUEST_SHUFFLE_ABORT => dag::decode_shuffle_abort(body),
        REQUEST_RAFT_VOTE
        | REQUEST_RAFT_PRE_VOTE
        | REQUEST_RAFT_APPEND
        | REQUEST_RAFT_SNAPSHOT
        | REQUEST_RAFT_TRANSFER_LEADER
        | REQUEST_RAFT_CLIENT_WRITE
        | REQUEST_RAFT_HEARTBEAT => Ok(Request::MetastoreRpc {
            kind,
            payload: body,
        }),
        REQUEST_TX_BEGIN => dtx::decode_tx_begin(body),
        REQUEST_TX_QUERY => dtx::decode_tx_query(body),
        REQUEST_TX_QUERY_STREAM => dtx::decode_tx_query_stream(body),
        REQUEST_TX_INSERT => dtx::decode_tx_insert(body),
        REQUEST_TX_SAVEPOINT => dtx::decode_tx_savepoint(body),
        REQUEST_TX_PREPARE => dtx::decode_tx_prepare(body),
        REQUEST_TX_COMMIT => dtx::decode_tx_commit(body),
        REQUEST_TX_ABORT => dtx::decode_tx_abort(body),
        REQUEST_BACKUP_SHARD => backup::decode_backup_shard(body),
        REQUEST_RESTORE_SHARD => backup::decode_restore_shard(body),
        REQUEST_KILL_BACKUP => backup::decode_kill_backup(body),
        REQUEST_SEARCH_TERM_STATS => search::decode_search_term_stats(body),
        REQUEST_SEARCH_SCATTER => search::decode_search_scatter(body),
        REQUEST_FETCH_BY_LOCATOR => search::decode_fetch_by_locator(body),
        REQUEST_SEARCH_RELEASE_SNAPSHOT => search::decode_search_release_snapshot(body),
        REQUEST_HELLO => session::decode_hello_request(body),
        _ => Err(invalid("unknown request kind")),
    }
}
