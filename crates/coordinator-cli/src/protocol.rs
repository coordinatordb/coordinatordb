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

use coordinator::{
    DataType, Error, ErrorCode, ParamValue, QueryParams, QueryResult, RowLocator,
    TableStatsSnapshot, Value,
};
use coordinator_cluster::{
    Bm25GlobalStatsEntry, ClusterStats, DagGroupByMode, DagJoinMode, DagPlanConfig,
    DagStageOutputTarget, DagStageScatterRequest, DagStageStreamRequest, FetchByLocatorRequest,
    MAX_SEARCH_BRANCHES, MAX_TERM_STATS_TERMS, MAX_TWO_PHASE_FETCH_COLUMNS,
    MAX_TWO_PHASE_FETCH_ROWS, PlannerSettings, SearchScatterBranch, SearchScatterRequest,
    SearchTermStatsRequest, SearchTermStatsResponse, ShardBackupRequest, ShardBackupResult,
    ShardRestoreRequest, ShardRestoreResult, ShuffleInputSpec, ShuffleMode, ShufflePrepareRequest,
    TxSavepointOp, bm25_global_stats_from_entries, bm25_global_stats_to_entries,
};
use coordinator_columns::{
    Block, BlockSchema, NullKeyPolicy, WireCompression, decode_block_wire,
    encode_block_wire_chunked,
};
use coordinator_fileformat::{leb128, value_codec};
use coordinator_memory::MemoryTracker;
use serde::{Deserialize, Serialize};
use std::io::{self, IoSlice, Read, Write};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[derive(Debug)]
struct RowBinaryLayout {
    types: Vec<DataType>,
}
impl RowBinaryLayout {
    fn new(types: &[DataType]) -> Self {
        Self {
            types: types.to_vec(),
        }
    }
    fn encode(&self, row: &[Value], out: &mut Vec<u8>) -> Result<(), Error> {
        if row.len() != self.types.len() {
            return Err(Error::internal(
                "Result row has a different number of columns",
            ));
        }
        for (ty, value) in self.types.iter().zip(row) {
            value_codec::write_value(ty, value, out)?;
        }
        Ok(())
    }
}
fn write_varint(value: u64, out: &mut Vec<u8>) {
    leb128::write_var_uint(value, out);
}

/** The default largest payload a frame may carry: 16 MiB. */
pub const MAX_FRAME: usize = 16 * 1024 * 1024;
/** The smallest configurable frame capacity, leaving room for control responses. */
pub const MIN_FRAME: usize = 1024;

/**
 * The protocol version this build speaks. It changes whenever a frame layout or the
 * meaning of a kind or status byte changes; client and server must speak the same
 * version. Version 22 adds distributed hybrid search inter-node RPCs over
 * [`HELLO_FLAG_LOCAL_ONLY`] ([`REQUEST_SEARCH_TERM_STATS`], [`REQUEST_SEARCH_SCATTER`],
 * [`REQUEST_FETCH_BY_LOCATOR`], [`REQUEST_SEARCH_RELEASE_SNAPSHOT`]) and `Float64`
 * query setting wire encoding.
 *
 * Version 23 adds end-user [`coordinator::ExecutionIdentity`] propagation across
 * inter-node shard RPCs ([`REQUEST_SHARD_QUERY`], [`REQUEST_SHARD_QUERY_STREAM`],
 * [`REQUEST_SHARD_INSERT`], [`REQUEST_DAG_STAGE_SCATTER`], [`REQUEST_DAG_STAGE_STREAM`],
 * [`REQUEST_TX_QUERY`], [`REQUEST_TX_QUERY_STREAM`], [`REQUEST_TX_INSERT`],
 * [`REQUEST_SEARCH_SCATTER`]) so row policies and settings profiles are enforced
 * identically on remote shards.
 *
 * Keep the error response layout (see [`error_response`]) in every later version:
 * a server refuses a hello of another version with an error response, and the
 * client can print that refusal only if it can still read it.
 */
pub const PROTOCOL_VERSION: u32 = 23;

/** Maximum allowed byte length of one full-text query string in `REQUEST_SEARCH_TERM_STATS`. */
pub const MAX_SEARCH_PROBE_QUERY_BYTES: usize = 64 * 1024;

/** HELLO session flag: execute all statements locally only (never forward to `<cluster>`). */
pub const HELLO_FLAG_LOCAL_ONLY: u8 = 0x01;
/** HELLO session flag: open a per-shard primary->replica replication stream. */
pub const HELLO_FLAG_REPLICATION: u8 = 0x02;
/** HELLO session flag: open an async Raft metastore RPC session (bypasses SQL worker pool). */
pub const HELLO_FLAG_METASTORE: u8 = 0x04;

/** A byte count in the largest binary unit that keeps the number at least one. */
pub(crate) fn binary_size(bytes: u64) -> String {
    const UNITS: [&str; 7] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.2} {}", UNITS[unit])
}

/** An exact binary size such as `16 MiB`, or plain bytes for other values. */
pub(crate) fn message_size(bytes: usize) -> String {
    const UNITS: [(&str, usize); 4] = [
        ("GiB", 1 << 30),
        ("MiB", 1 << 20),
        ("KiB", 1 << 10),
        ("B", 1),
    ];
    for (name, size) in UNITS {
        if bytes >= size && bytes.is_multiple_of(size) {
            return format!("{} {name}", bytes / size);
        }
    }
    format!("{bytes} B")
}

fn result_too_large(max_message: usize) -> String {
    format!(
        "result exceeds the {} response limit",
        message_size(max_message)
    )
}

fn frame_too_large(max_message: usize) -> String {
    format!("frame exceeds the {} limit", message_size(max_message))
}

/** The bytes of an error response before its text: the status and the 2-byte code. */
const ERROR_HEADER: usize = 3;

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
    /** The protocol version the server speaks. */
    pub protocol: u32,
    /** The largest frame payload the server accepts and sends. */
    pub max_message_size: u32,
    /** The server release (`0.1.0`). */
    pub version: &'a str,
    /** The session's selected database name, as accepted by the server. */
    pub database: &'a str,
}

/**
 * Write the response `payload` as one frame and flush it.
 *
 * # Errors
 *
 * The errors of [`write_parts`]: `payload` is longer than [`MAX_FRAME`]
 * ([`ErrorCode::ResponseTooLarge`]; the response builders never produce one), or
 * the writer fails.
 *
 * # Examples
 *
 * ```text
 * write_frame(&mut stream, &response)?;   // sends the 4-byte length + the payload
 * ```
 */
#[cfg(test)]
pub fn write_frame(writer: &mut impl Write, payload: &[u8]) -> io::Result<()> {
    write_frame_with_limit(writer, payload, MAX_FRAME)
}

/** [`write_frame`] with `max_message` as the payload ceiling. */
#[cfg(test)]
pub fn write_frame_with_limit(
    writer: &mut impl Write,
    payload: &[u8],
    max_message: usize,
) -> io::Result<()> {
    write_parts(writer, &[payload], ErrorCode::ResponseTooLarge, max_message)
}

/** Asynchronous response frame writer sending a 4-byte big-endian length prefix and `payload`. */
pub async fn write_frame_with_limit_async(
    writer: &mut (impl AsyncWrite + Unpin),
    payload: &[u8],
    max_message: usize,
) -> io::Result<()> {
    if payload.len() > max_message {
        let error = Error::new(ErrorCode::ResponseTooLarge, result_too_large(max_message));
        return Err(io::Error::new(io::ErrorKind::InvalidInput, error));
    }
    let header = (payload.len() as u32).to_be_bytes();
    writer.write_all(&header).await?;
    writer.write_all(payload).await?;
    writer.flush().await
}

/**
 * Send `sql` as a [`REQUEST_QUERY`] frame. The SQL is not copied: the kind byte and
 * the text go out in one vectored write.
 *
 * # Errors
 *
 * [`io::ErrorKind::InvalidInput`] wrapping [`ErrorCode::RequestTooLarge`] when `sql`
 * is [`MAX_FRAME`] bytes or longer (the kind byte must fit too); nothing is written
 * then. Otherwise the writer's errors.
 *
 * # Examples
 *
 * ```text
 * write_query(&mut stream, "SELECT 1;")?;   // 00 00 00 0A  00 "SELECT 1;"
 * ```
 */
#[cfg(test)]
pub fn write_query(writer: &mut impl Write, sql: &str) -> io::Result<()> {
    write_query_with_limit(writer, sql, MAX_FRAME)
}

/** [`write_query`] with `max_message` as the payload ceiling. */
pub fn write_query_with_limit(
    writer: &mut impl Write,
    sql: &str,
    max_message: usize,
) -> io::Result<()> {
    write_parts(
        writer,
        &[&[REQUEST_QUERY], sql.as_bytes()],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Append an optional [`coordinator::ExecutionIdentity`] to a wire payload. */
fn append_execution_identity(
    payload: &mut Vec<u8>,
    identity: Option<&coordinator::ExecutionIdentity>,
) {
    match identity {
        None => payload.push(0),
        Some(id) => {
            payload.push(1);
            push_short_str(payload, &id.user);
            match &id.active_roles {
                coordinator::ActiveRoleSet::All => payload.push(0),
                coordinator::ActiveRoleSet::None => payload.push(1),
                coordinator::ActiveRoleSet::Named(roles) => {
                    payload.push(2);
                    payload.extend_from_slice(&(roles.len() as u32).to_be_bytes());
                    for role in roles {
                        push_short_str(payload, role);
                    }
                }
            }
            payload.extend_from_slice(&id.access_version.to_be_bytes());
        }
    }
}

/** Decode an optional [`coordinator::ExecutionIdentity`] from the head of `r` (empty = `None`). */
fn decode_optional_execution_identity(
    r: &mut &[u8],
) -> Result<Option<coordinator::ExecutionIdentity>, Error> {
    let invalid = || Error::new(ErrorCode::ProtocolError, "invalid execution identity");
    if r.is_empty() {
        return Ok(None);
    }
    match take_u8(r) {
        Some(0) => Ok(None),
        Some(1) => {
            let user = take_str_ref(r).ok_or_else(invalid)?.to_owned();
            let active_roles = match take_u8(r) {
                Some(0) => coordinator::ActiveRoleSet::All,
                Some(1) => coordinator::ActiveRoleSet::None,
                Some(2) => {
                    let count = take_be_u32(r).ok_or_else(invalid)? as usize;
                    if count > 4096 {
                        return Err(invalid());
                    }
                    let mut roles = Vec::with_capacity(count.min(64));
                    for _ in 0..count {
                        roles.push(take_str_ref(r).ok_or_else(invalid)?.to_owned());
                    }
                    coordinator::ActiveRoleSet::Named(roles)
                }
                _ => return Err(invalid()),
            };
            let access_version = take_be_u64(r).ok_or_else(invalid)?;
            Ok(Some(coordinator::ExecutionIdentity {
                user,
                active_roles,
                access_version,
            }))
        }
        _ => Err(invalid()),
    }
}

/** Send a [`REQUEST_SHARD_QUERY`] frame executing `sql` under `identity` on a remote shard. */
pub fn write_shard_query_with_limit(
    writer: &mut impl Write,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(sql.len() + settings.len() * 24 + 32);
    payload.push(REQUEST_SHARD_QUERY);
    append_execution_identity(&mut payload, identity);
    append_settings(&mut payload, settings)?;
    payload.extend_from_slice(sql.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_SHARD_QUERY_STREAM`] frame streaming `sql` under `identity` on a remote shard. */
pub fn write_shard_query_stream_with_limit(
    writer: &mut impl Write,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(sql.len() + settings.len() * 24 + 32);
    payload.push(REQUEST_SHARD_QUERY_STREAM);
    append_execution_identity(&mut payload, identity);
    append_settings(&mut payload, settings)?;
    payload.extend_from_slice(sql.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send one statement and its typed request-level settings. */
pub fn write_query_settings_with_limit(
    writer: &mut impl Write,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(sql.len() + settings.len() * 24 + 3);
    payload.push(REQUEST_QUERY_SETTINGS);
    append_settings(&mut payload, settings)?;
    payload.extend_from_slice(sql.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send one statement requesting framed streaming result batches. */
pub fn write_query_stream_with_limit(
    writer: &mut impl Write,
    sql: &str,
    max_message: usize,
) -> io::Result<()> {
    write_parts(
        writer,
        &[&[REQUEST_QUERY_STREAM], sql.as_bytes()],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send one statement and typed request-level settings requesting framed streaming batches. */
pub fn write_query_stream_settings_with_limit(
    writer: &mut impl Write,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(sql.len() + settings.len() * 24 + 3);
    payload.push(REQUEST_QUERY_STREAM_SETTINGS);
    append_settings(&mut payload, settings)?;
    payload.extend_from_slice(sql.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send one parameterized SQL statement with bound parameters and request settings. */
#[allow(dead_code)]
pub fn write_query_params_with_limit(
    writer: &mut impl Write,
    sql: &str,
    params: &QueryParams,
    settings: &[coordinator_sql::Setting],
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(sql.len() + 64);
    payload.push(REQUEST_QUERY_PARAMS);
    append_settings(&mut payload, settings)?;
    append_query_params(&mut payload, params)?;
    let sql_len = u32::try_from(sql.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "SQL text is too long"))?;
    payload.extend_from_slice(&sql_len.to_be_bytes());
    payload.extend_from_slice(sql.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_PREPARE`] frame registering a session prepared statement. */
#[allow(dead_code)]
pub fn write_prepare_with_limit(
    writer: &mut impl Write,
    name: &str,
    param_types: &[&str],
    sql: &str,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(name.len() + sql.len() + 16);
    payload.push(REQUEST_PREPARE);
    push_short_str(&mut payload, name);
    let count = u16::try_from(param_types.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "too many PREPARE parameter types",
        )
    })?;
    payload.extend_from_slice(&count.to_be_bytes());
    for ty in param_types {
        push_short_str(&mut payload, ty);
    }
    payload.extend_from_slice(sql.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_EXECUTE`] frame running prepared `name` with typed parameters. */
#[allow(dead_code)]
pub fn write_execute_with_limit(
    writer: &mut impl Write,
    name: &str,
    params: &QueryParams,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(name.len() + 64);
    payload.push(REQUEST_EXECUTE);
    push_short_str(&mut payload, name);
    append_query_params(&mut payload, params)?;
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_DEALLOCATE`] frame dropping one prepared statement or all (`None`). */
#[allow(dead_code)]
pub fn write_deallocate_with_limit(
    writer: &mut impl Write,
    name: Option<&str>,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(2 + name.map_or(0, str::len));
    payload.push(REQUEST_DEALLOCATE);
    match name {
        Some(name) => {
            payload.push(0);
            payload.extend_from_slice(name.as_bytes());
        }
        None => payload.push(1),
    }
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Encode one [`ParamValue`] as tag (`0`=untyped NULL, `1`=typed RowBinary, `2`=typed NULL). */
#[allow(dead_code)]
fn append_param_value(payload: &mut Vec<u8>, param: &ParamValue) -> io::Result<()> {
    if param.value.is_null() {
        if let Some(ty) = &param.ty {
            payload.push(2);
            push_short_str(payload, &ty.to_string());
        } else {
            payload.push(0);
        }
        return Ok(());
    }
    let ty = param.data_type();
    let ty_name = ty.to_string();
    let mut encoded = Vec::new();
    value_codec::write_value(&ty, &param.value, &mut encoded)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    let val_len = u32::try_from(encoded.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "encoded parameter value is too long",
        )
    })?;
    payload.push(1);
    push_short_str(payload, &ty_name);
    payload.extend_from_slice(&val_len.to_be_bytes());
    payload.extend_from_slice(&encoded);
    Ok(())
}

/** Encode [`QueryParams`] (positional values followed by named values). */
#[allow(dead_code)]
fn append_query_params(payload: &mut Vec<u8>, params: &QueryParams) -> io::Result<()> {
    let pos_count = u32::try_from(params.positional.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "too many positional parameters",
        )
    })?;
    payload.extend_from_slice(&pos_count.to_be_bytes());
    for param in &params.positional {
        append_param_value(payload, param)?;
    }
    let named_count = u32::try_from(params.named.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many named parameters"))?;
    payload.extend_from_slice(&named_count.to_be_bytes());
    for (name, param) in &params.named {
        push_short_str(payload, name);
        append_param_value(payload, param)?;
    }
    Ok(())
}

/** Decode one [`ParamValue`] from wire bytes. */
fn decode_param_value(rest: &mut &[u8]) -> Result<ParamValue, Error> {
    let invalid = || Error::new(ErrorCode::ProtocolError, "invalid query parameter payload");
    let tag = take_byte(rest).ok_or_else(invalid)?;
    match tag {
        0 => Ok(ParamValue::untyped(Value::Null)),
        2 => {
            let ty_name = read_short_str(rest).ok_or_else(invalid)?;
            let ty = DataType::from_name(&ty_name).map_err(|_| invalid())?;
            Ok(ParamValue::typed(Value::Null, ty))
        }
        1 => {
            let ty_name = read_short_str(rest).ok_or_else(invalid)?;
            let ty = DataType::from_name(&ty_name).map_err(|_| invalid())?;
            let (len_bytes, after_len) = rest.split_first_chunk::<4>().ok_or_else(invalid)?;
            let len = u32::from_be_bytes(*len_bytes) as usize;
            let (mut val_bytes, after_val) = after_len.split_at_checked(len).ok_or_else(invalid)?;
            let value = value_codec::read_value(&ty, &mut val_bytes).map_err(|_| invalid())?;
            if !val_bytes.is_empty() {
                return Err(invalid());
            }
            *rest = after_val;
            Ok(ParamValue::typed(value, ty))
        }
        _ => Err(invalid()),
    }
}

/** Hard ceiling on positional + named bind parameters decoded from a single native TCP frame. */
const MAX_QUERY_PARAMS: usize = 65_535;

/** Decode [`QueryParams`] from wire bytes. */
fn decode_query_params(rest: &mut &[u8]) -> Result<QueryParams, Error> {
    let invalid = || Error::new(ErrorCode::ProtocolError, "invalid query parameters payload");
    let (pos_bytes, after_pos) = rest.split_first_chunk::<4>().ok_or_else(invalid)?;
    *rest = after_pos;
    let pos_count = u32::from_be_bytes(*pos_bytes) as usize;
    if pos_count > MAX_QUERY_PARAMS {
        return Err(Error::new(
            ErrorCode::ProtocolError,
            format!("too many positional query parameters ({pos_count} > {MAX_QUERY_PARAMS})"),
        ));
    }
    let mut positional = Vec::with_capacity(pos_count.min(256));
    for _ in 0..pos_count {
        positional.push(decode_param_value(rest)?);
    }
    let (named_bytes, after_named) = rest.split_first_chunk::<4>().ok_or_else(invalid)?;
    *rest = after_named;
    let named_count = u32::from_be_bytes(*named_bytes) as usize;
    if named_count > MAX_QUERY_PARAMS || pos_count.saturating_add(named_count) > MAX_QUERY_PARAMS {
        return Err(Error::new(
            ErrorCode::ProtocolError,
            format!(
                "too many query parameters ({} > {MAX_QUERY_PARAMS})",
                pos_count.saturating_add(named_count)
            ),
        ));
    }
    let mut named = std::collections::HashMap::with_capacity(named_count.min(256));
    for _ in 0..named_count {
        let name = read_short_str(rest).ok_or_else(invalid)?;
        let value = decode_param_value(rest)?;
        named.insert(name, value);
    }
    Ok(QueryParams {
        positional,
        declared_types: Vec::new(),
        named,
        resolve_bare_identifiers: false,
    })
}

/** Build an empty [`STATUS_OK`] response (used by `REQUEST_PREPARE` / `REQUEST_DEALLOCATE`). */
pub fn ok_empty_response() -> Vec<u8> {
    vec![STATUS_OK]
}

/** Begin a streaming INSERT, then use `write_insert_data` and `write_insert_end`. */
pub fn write_insert_with_limit(
    writer: &mut impl Write,
    prefix: &str,
    format: &str,
    settings: &[coordinator_sql::Setting],
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(prefix.len() + format.len() + settings.len() * 24 + 5);
    payload.push(REQUEST_INSERT);
    append_settings(&mut payload, settings)?;
    let length = u16::try_from(format.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "format name is too long"))?;
    payload.extend_from_slice(&length.to_be_bytes());
    payload.extend_from_slice(format.as_bytes());
    payload.extend_from_slice(prefix.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/**
 * Begin a shard-forwarded streaming `INSERT` (`REQUEST_SHARD_INSERT`) carrying optional
 * end-user [`coordinator::ExecutionIdentity`], then send `write_insert_data` and `write_insert_end`.
 */
pub fn write_shard_insert_with_limit(
    writer: &mut impl Write,
    prefix: &str,
    format: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(prefix.len() + format.len() + settings.len() * 24 + 32);
    payload.push(REQUEST_SHARD_INSERT);
    append_execution_identity(&mut payload, identity);
    append_settings(&mut payload, settings)?;
    let length = u16::try_from(format.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "format name is too long"))?;
    payload.extend_from_slice(&length.to_be_bytes());
    payload.extend_from_slice(format.as_bytes());
    payload.extend_from_slice(prefix.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

pub fn write_insert_data(
    writer: &mut impl Write,
    data: &[u8],
    max_message: usize,
) -> io::Result<()> {
    write_parts(
        writer,
        &[&[REQUEST_INSERT_DATA], data],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

pub fn write_insert_end(writer: &mut impl Write, max_message: usize) -> io::Result<()> {
    write_parts(
        writer,
        &[&[REQUEST_INSERT_END]],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Import an uploaded file through the same native session as ordinary SQL. */
pub fn write_import_with_limit(
    writer: &mut impl Write,
    upload: &str,
    max_message: usize,
) -> io::Result<()> {
    write_parts(
        writer,
        &[&[REQUEST_IMPORT], upload.as_bytes()],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

fn append_settings(payload: &mut Vec<u8>, settings: &[coordinator_sql::Setting]) -> io::Result<()> {
    let invalid = |message: &str| io::Error::new(io::ErrorKind::InvalidInput, message.to_owned());
    let count = u16::try_from(settings.len()).map_err(|_| invalid("too many query settings"))?;
    payload.extend_from_slice(&count.to_be_bytes());
    for setting in settings {
        let name = setting.name.as_bytes();
        let length =
            u16::try_from(name.len()).map_err(|_| invalid("query setting name is too long"))?;
        if length & 0xC000 != 0 {
            return Err(invalid("query setting name is too long"));
        }
        match &setting.value {
            coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
                value: coordinator_sql::NumberValue::UInt64(value),
                ..
            }) => {
                payload.extend_from_slice(&length.to_be_bytes());
                payload.extend_from_slice(name);
                payload.extend_from_slice(&value.to_be_bytes());
            }
            coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
                value: coordinator_sql::NumberValue::Float64(value),
                ..
            }) => {
                if !value.is_finite() {
                    return Err(invalid("query setting float must be finite"));
                }
                payload.extend_from_slice(&(length | 0x4000).to_be_bytes());
                payload.extend_from_slice(name);
                payload.extend_from_slice(&value.to_be_bytes());
            }
            coordinator_sql::Literal::Text(text) => {
                let value_length = u32::try_from(text.len())
                    .map_err(|_| invalid("query setting text is too long"))?;
                payload.extend_from_slice(&(length | 0x8000).to_be_bytes());
                payload.extend_from_slice(name);
                payload.extend_from_slice(&value_length.to_be_bytes());
                payload.extend_from_slice(text.as_bytes());
            }
            coordinator_sql::Literal::True | coordinator_sql::Literal::False => {
                let value = u64::from(matches!(setting.value, coordinator_sql::Literal::True));
                payload.extend_from_slice(&length.to_be_bytes());
                payload.extend_from_slice(name);
                payload.extend_from_slice(&value.to_be_bytes());
            }
            _ => {
                return Err(invalid(
                    "query setting must be an unsigned integer, finite float, or text",
                ));
            }
        }
    }
    Ok(())
}

/**
 * Send a [`REQUEST_HELLO`] frame selecting `database` for this client session.
 *
 * # Errors
 *
 * [`io::ErrorKind::InvalidInput`] wrapping [`ErrorCode::RequestTooLarge`] when the
 * payload exceeds [`MAX_FRAME`]; nothing is written then. Otherwise the writer's
 * errors.
 *
 * # Examples
 *
 * ```text
 * write_hello_with_metadata(&mut stream, "cli", "0.1.0", "default", "", "default", metadata)?;
 * ```
 */
/** Write a hello with default flags (`0`) and the client metadata exposed by `system.running_queries`. */
pub fn write_hello_with_metadata(
    writer: &mut impl Write,
    client_name: &str,
    client_version: &str,
    user: &str,
    password: &str,
    database: &str,
    metadata: ClientMetadata<'_>,
) -> io::Result<()> {
    write_hello_with_flags(
        writer,
        0,
        client_name,
        client_version,
        user,
        password,
        database,
        metadata,
    )
}

/** Write a hello with explicit session `flags` (e.g. [`HELLO_FLAG_LOCAL_ONLY`]). */
#[allow(clippy::too_many_arguments)]
pub fn write_hello_with_flags(
    writer: &mut impl Write,
    flags: u8,
    client_name: &str,
    client_version: &str,
    user: &str,
    password: &str,
    database: &str,
    metadata: ClientMetadata<'_>,
) -> io::Result<()> {
    let length = |text: &str, what: &str| {
        u16::try_from(text.len())
            .map(|length| length.to_be_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, format!("{what} is too long")))
    };
    let version_len = length(client_version, "Client version")?;
    let name_len = length(client_name, "Client name")?;
    let os_user_len = length(metadata.os_user, "OS user")?;
    let hostname_len = length(metadata.client_hostname, "Client hostname")?;
    let agent_len = length(metadata.client_agent, "Client agent")?;
    let user_len = length(user, "User")?;
    let password_len = length(password, "Password")?;
    let mut body = Vec::with_capacity(65 + user.len() + password.len() + database.len());
    body.push(REQUEST_HELLO);
    body.extend_from_slice(&PROTOCOL_VERSION.to_be_bytes());
    body.push(flags);
    body.extend_from_slice(&version_len);
    body.extend_from_slice(client_version.as_bytes());
    body.extend_from_slice(&name_len);
    body.extend_from_slice(client_name.as_bytes());
    body.extend_from_slice(&os_user_len);
    body.extend_from_slice(&hostname_len);
    body.extend_from_slice(&agent_len);
    body.extend_from_slice(&metadata.client_revision.to_be_bytes());
    body.extend_from_slice(metadata.os_user.as_bytes());
    body.extend_from_slice(metadata.client_hostname.as_bytes());
    body.extend_from_slice(metadata.client_agent.as_bytes());
    body.extend_from_slice(&user_len);
    body.extend_from_slice(user.as_bytes());
    body.extend_from_slice(&password_len);
    body.extend_from_slice(password.as_bytes());
    body.extend_from_slice(database.as_bytes());
    write_parts(writer, &[&body], ErrorCode::RequestTooLarge, MAX_FRAME)
}

/** Send a [`REQUEST_NODE_STATUS`] probe frame. */
pub fn write_node_status(writer: &mut impl Write) -> io::Result<()> {
    write_parts(
        writer,
        &[&[REQUEST_NODE_STATUS]],
        ErrorCode::RequestTooLarge,
        MAX_FRAME,
    )
}

/** Replica handshake reply decoded from a [`REQUEST_REPL_HANDSHAKE`] response. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplHandshakeReply {
    pub replica_id: String,
    pub epoch: u64,
    pub applied_lsn: u64,
    pub needs_bootstrap: bool,
}

/** Send a [`REQUEST_REPL_HANDSHAKE`] frame. */
pub fn write_repl_handshake(
    writer: &mut impl Write,
    shard_id: &str,
    primary_id: &str,
    epoch: u64,
    head_lsn: u64,
    min_lsn: u64,
    max_message: usize,
) -> io::Result<()> {
    let mut body = Vec::with_capacity(32 + shard_id.len() + primary_id.len());
    body.push(REQUEST_REPL_HANDSHAKE);
    push_short_str(&mut body, shard_id);
    push_short_str(&mut body, primary_id);
    body.extend_from_slice(&epoch.to_be_bytes());
    body.extend_from_slice(&head_lsn.to_be_bytes());
    body.extend_from_slice(&min_lsn.to_be_bytes());
    write_parts(writer, &[&body], ErrorCode::RequestTooLarge, max_message)
}

/** Encode a [`STATUS_OK`] response to [`REQUEST_REPL_HANDSHAKE`]. */
pub fn repl_handshake_response(reply: &ReplHandshakeReply) -> Vec<u8> {
    let mut out = Vec::with_capacity(24 + reply.replica_id.len());
    out.push(STATUS_OK);
    push_short_str(&mut out, &reply.replica_id);
    out.extend_from_slice(&reply.epoch.to_be_bytes());
    out.extend_from_slice(&reply.applied_lsn.to_be_bytes());
    out.push(u8::from(reply.needs_bootstrap));
    out
}

/** Decode the body after [`STATUS_OK`] of a [`REQUEST_REPL_HANDSHAKE`] response. */
pub fn decode_repl_handshake_response(mut body: &[u8]) -> Option<ReplHandshakeReply> {
    let replica_id = read_short_str(&mut body)?;
    let epoch = take_be_u64(&mut body)?;
    let applied_lsn = take_be_u64(&mut body)?;
    let needs_bootstrap = take_byte(&mut body)? != 0;
    if !body.is_empty() {
        return None;
    }
    Some(ReplHandshakeReply {
        replica_id,
        epoch,
        applied_lsn,
        needs_bootstrap,
    })
}

/** Send a [`REQUEST_REPL_ENTRY`] frame. */
pub fn write_repl_entry(
    writer: &mut impl Write,
    epoch: u64,
    lsn: u64,
    ack_durable: bool,
    has_files: bool,
    entry_bytes: &[u8],
    max_message: usize,
) -> io::Result<()> {
    let mut hdr = Vec::with_capacity(18);
    hdr.push(REQUEST_REPL_ENTRY);
    hdr.extend_from_slice(&epoch.to_be_bytes());
    hdr.extend_from_slice(&lsn.to_be_bytes());
    let flags = u8::from(ack_durable) | (u8::from(has_files) << 1);
    hdr.push(flags);
    write_parts(
        writer,
        &[&hdr, entry_bytes],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_REPL_CHUNK`] frame. */
#[allow(clippy::too_many_arguments)]
pub fn write_repl_chunk(
    writer: &mut impl Write,
    table_id: u128,
    part_name: &str,
    rel_path: &str,
    offset: u64,
    total_len: u64,
    data: &[u8],
    max_message: usize,
) -> io::Result<()> {
    let mut hdr = Vec::with_capacity(40 + part_name.len() + rel_path.len());
    hdr.push(REQUEST_REPL_CHUNK);
    hdr.extend_from_slice(&table_id.to_be_bytes());
    push_short_str(&mut hdr, part_name);
    push_short_str(&mut hdr, rel_path);
    hdr.extend_from_slice(&offset.to_be_bytes());
    hdr.extend_from_slice(&total_len.to_be_bytes());
    write_parts(
        writer,
        &[&hdr, data],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_REPL_BLOB_REF`] frame for zero-copy shared-bucket replication. */
pub fn write_repl_blob_ref(
    writer: &mut impl Write,
    table_id: u128,
    part_name: &str,
    rel_path: &str,
    blob_ref: &[u8],
    max_message: usize,
) -> io::Result<()> {
    let mut hdr = Vec::with_capacity(24 + part_name.len() + rel_path.len());
    hdr.push(REQUEST_REPL_BLOB_REF);
    hdr.extend_from_slice(&table_id.to_be_bytes());
    push_short_str(&mut hdr, part_name);
    push_short_str(&mut hdr, rel_path);
    write_parts(
        writer,
        &[&hdr, blob_ref],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Encode a [`RemoteBlobRef`](coordinator_files::RemoteBlobRef) into compact binary wire bytes. */
pub fn encode_remote_blob_ref(blob: &coordinator_files::RemoteBlobRef) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        32 + blob.bucket_identity.len() + blob.disk_name.len() + blob.remote_key.len(),
    );
    push_short_str(&mut out, &blob.bucket_identity);
    push_short_str(&mut out, &blob.disk_name);
    out.extend_from_slice(&blob.blob_id.to_be_bytes());
    push_short_str(&mut out, &blob.remote_key);
    out.extend_from_slice(&blob.size.to_be_bytes());
    out.extend_from_slice(&blob.crc32c.to_be_bytes());
    out
}

/** Decode a [`RemoteBlobRef`](coordinator_files::RemoteBlobRef) from compact binary wire bytes. */
pub fn decode_remote_blob_ref(mut body: &[u8]) -> Option<coordinator_files::RemoteBlobRef> {
    let bucket_identity = take_str_ref(&mut body)?.to_owned();
    let disk_name = take_str_ref(&mut body)?.to_owned();
    let blob_id = take_be_u128(&mut body)?;
    let remote_key = take_str_ref(&mut body)?.to_owned();
    let size = take_be_u64(&mut body)?;
    let crc32c = take_be_u32(&mut body)?;
    if !body.is_empty() {
        return None;
    }
    Some(coordinator_files::RemoteBlobRef {
        bucket_identity,
        disk_name,
        blob_id,
        remote_key,
        size,
        crc32c,
    })
}

/** Send a [`REQUEST_REPL_COMMIT`] frame. */
pub fn write_repl_commit(
    writer: &mut impl Write,
    epoch: u64,
    lsn: u64,
    ack_durable: bool,
    sha256: &[u8; 32],
    max_message: usize,
) -> io::Result<()> {
    let mut body = Vec::with_capacity(50);
    body.push(REQUEST_REPL_COMMIT);
    body.extend_from_slice(&epoch.to_be_bytes());
    body.extend_from_slice(&lsn.to_be_bytes());
    body.push(u8::from(ack_durable));
    body.extend_from_slice(sha256);
    write_parts(writer, &[&body], ErrorCode::RequestTooLarge, max_message)
}

/** Encode a [`STATUS_OK`] replication ACK `(epoch, acked_lsn)`. */
pub fn repl_ack_response(epoch: u64, acked_lsn: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(17);
    out.push(STATUS_OK);
    out.extend_from_slice(&epoch.to_be_bytes());
    out.extend_from_slice(&acked_lsn.to_be_bytes());
    out
}

/** Decode `(epoch, acked_lsn)` from the body after [`STATUS_OK`] of a replication ACK. */
pub fn decode_repl_ack(mut body: &[u8]) -> Option<(u64, u64)> {
    let epoch = take_be_u64(&mut body)?;
    let acked_lsn = take_be_u64(&mut body)?;
    if !body.is_empty() {
        return None;
    }
    Some((epoch, acked_lsn))
}

/** Send a [`REQUEST_REPL_BOOTSTRAP_BEGIN`] frame. */
pub fn write_repl_bootstrap_begin(
    writer: &mut impl Write,
    shard_id: &str,
    epoch: u64,
    snapshot_lsn: u64,
    catalog_blob: &[u8],
    max_message: usize,
) -> io::Result<()> {
    let mut hdr = Vec::with_capacity(20 + shard_id.len());
    hdr.push(REQUEST_REPL_BOOTSTRAP_BEGIN);
    push_short_str(&mut hdr, shard_id);
    hdr.extend_from_slice(&epoch.to_be_bytes());
    hdr.extend_from_slice(&snapshot_lsn.to_be_bytes());
    write_parts(
        writer,
        &[&hdr, catalog_blob],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_REPL_BOOTSTRAP_FILE`] frame. */
#[allow(clippy::too_many_arguments)]
pub fn write_repl_bootstrap_file(
    writer: &mut impl Write,
    kind: u8,
    table_id: u128,
    part_name: &str,
    rel_path: &str,
    offset: u64,
    total_len: u64,
    finish_part: bool,
    data: &[u8],
    max_message: usize,
) -> io::Result<()> {
    let mut hdr = Vec::with_capacity(42 + part_name.len() + rel_path.len());
    hdr.push(REQUEST_REPL_BOOTSTRAP_FILE);
    hdr.push(kind);
    hdr.extend_from_slice(&table_id.to_be_bytes());
    push_short_str(&mut hdr, part_name);
    push_short_str(&mut hdr, rel_path);
    hdr.extend_from_slice(&offset.to_be_bytes());
    hdr.extend_from_slice(&total_len.to_be_bytes());
    hdr.push(u8::from(finish_part));
    write_parts(
        writer,
        &[&hdr, data],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_REPL_BOOTSTRAP_END`] frame. */
pub fn write_repl_bootstrap_end(
    writer: &mut impl Write,
    epoch: u64,
    snapshot_lsn: u64,
    sha256: &[u8; 32],
    max_message: usize,
) -> io::Result<()> {
    let mut body = Vec::with_capacity(49);
    body.push(REQUEST_REPL_BOOTSTRAP_END);
    body.extend_from_slice(&epoch.to_be_bytes());
    body.extend_from_slice(&snapshot_lsn.to_be_bytes());
    body.extend_from_slice(sha256);
    write_parts(writer, &[&body], ErrorCode::RequestTooLarge, max_message)
}

fn take_byte(input: &mut &[u8]) -> Option<u8> {
    let (&b, rest) = input.split_first()?;
    *input = rest;
    Some(b)
}

fn take_be_u16(input: &mut &[u8]) -> Option<u16> {
    let (bytes, rest) = input.split_first_chunk::<2>()?;
    *input = rest;
    Some(u16::from_be_bytes(*bytes))
}

fn take_be_u32(input: &mut &[u8]) -> Option<u32> {
    let (bytes, rest) = input.split_first_chunk::<4>()?;
    *input = rest;
    Some(u32::from_be_bytes(*bytes))
}

fn take_long_str<'a>(input: &mut &'a [u8]) -> Option<&'a str> {
    let len = take_be_u32(input)? as usize;
    let (bytes, rest) = input.split_at_checked(len)?;
    *input = rest;
    std::str::from_utf8(bytes).ok()
}

fn push_long_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u32).to_be_bytes());
    buf.extend_from_slice(s.as_bytes());
}

/** Send a [`REQUEST_TABLE_STATS`] frame querying local row/byte totals of `db.table`. */
pub fn write_table_stats_with_limit(
    writer: &mut impl Write,
    db: &str,
    table: &str,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(db.len() + table.len() + 8);
    payload.push(REQUEST_TABLE_STATS);
    push_short_str(&mut payload, db);
    push_short_str(&mut payload, table);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Build the `STATUS_OK` response for [`REQUEST_TABLE_STATS`]. */
pub fn table_stats_response(stats: Option<TableStatsSnapshot>) -> Vec<u8> {
    let mut payload = Vec::with_capacity(18);
    payload.push(STATUS_OK);
    match stats {
        Some(s) => {
            payload.push(1);
            payload.extend_from_slice(&s.rows.to_be_bytes());
            payload.extend_from_slice(&s.bytes.to_be_bytes());
        }
        None => payload.push(0),
    }
    payload
}

/** Decode the body after `STATUS_OK` of a [`REQUEST_TABLE_STATS`] response. */
pub fn decode_table_stats(mut body: &[u8]) -> Option<Option<TableStatsSnapshot>> {
    let present = take_byte(&mut body)?;
    match present {
        0 if body.is_empty() => Some(None),
        1 => {
            let rows = take_be_u64(&mut body)?;
            let bytes = take_be_u64(&mut body)?;
            body.is_empty()
                .then_some(Some(TableStatsSnapshot { rows, bytes }))
        }
        _ => None,
    }
}

/** Send a [`REQUEST_SHUFFLE_PREPARE`] frame registering shuffle inboxes on a worker. */
pub fn write_shuffle_prepare_with_limit(
    writer: &mut impl Write,
    req: &ShufflePrepareRequest,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(128);
    payload.push(REQUEST_SHUFFLE_PREPARE);
    payload.extend_from_slice(&req.exchange_id.to_be_bytes());
    payload.extend_from_slice(&req.buffer_bytes.to_be_bytes());
    payload.extend_from_slice(&req.timeout_ms.to_be_bytes());
    payload.extend_from_slice(&(req.inputs.len() as u16).to_be_bytes());
    for input in &req.inputs {
        payload.extend_from_slice(&input.input_idx.to_be_bytes());
        payload.extend_from_slice(&(input.expected_senders as u32).to_be_bytes());
        payload.extend_from_slice(&(input.types.len() as u32).to_be_bytes());
        for ty in &input.types {
            push_short_str(&mut payload, &ty.to_string());
        }
    }
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

fn append_cluster_stats(payload: &mut Vec<u8>, stats: &ClusterStats) {
    payload.extend_from_slice(&(stats.len() as u32).to_be_bytes());
    for ((db, table), st) in stats {
        push_short_str(payload, db);
        push_short_str(payload, table);
        payload.extend_from_slice(&st.rows.to_be_bytes());
        payload.extend_from_slice(&st.bytes.to_be_bytes());
    }
}

fn decode_cluster_stats(r: &mut &[u8]) -> Result<ClusterStats, Error> {
    let invalid = |msg: &'static str| Error::new(ErrorCode::ProtocolError, msg);
    let count = take_be_u32(r).ok_or_else(|| invalid("invalid DAG cluster stats"))? as usize;
    let mut stats = ClusterStats::new();
    for _ in 0..count {
        let db = take_str_ref(r)
            .ok_or_else(|| invalid("invalid DAG cluster stats"))?
            .to_owned();
        let table = take_str_ref(r)
            .ok_or_else(|| invalid("invalid DAG cluster stats"))?
            .to_owned();
        let rows = take_be_u64(r).ok_or_else(|| invalid("invalid DAG cluster stats"))?;
        let bytes = take_be_u64(r).ok_or_else(|| invalid("invalid DAG cluster stats"))?;
        stats.insert((db, table), TableStatsSnapshot { rows, bytes });
    }
    Ok(stats)
}

fn append_dag_config(payload: &mut Vec<u8>, cfg: &DagPlanConfig) {
    payload.extend_from_slice(&(cfg.shard_count as u32).to_be_bytes());
    payload.extend_from_slice(&cfg.broadcast_threshold_bytes.to_be_bytes());
    payload.push(match cfg.join_mode {
        DagJoinMode::Auto => 0,
        DagJoinMode::Shuffle => 1,
        DagJoinMode::Broadcast => 2,
    });
    payload.push(match cfg.group_by_mode {
        DagGroupByMode::Auto => 0,
        DagGroupByMode::Shuffle => 1,
    });
    let mut opt_flags = 0u8;
    if cfg.optimizer.enable_cbo {
        opt_flags |= 1 << 0;
    }
    if cfg.optimizer.enable_join_reordering {
        opt_flags |= 1 << 1;
    }
    if cfg.optimizer.enable_runtime_bloom_filters {
        opt_flags |= 1 << 2;
    }
    if cfg.optimizer.read_merged_final {
        opt_flags |= 1 << 3;
    }
    payload.push(opt_flags);
    payload.extend_from_slice(&cfg.optimizer.runtime_filter_max_bytes.to_be_bytes());
}

fn decode_dag_config(r: &mut &[u8]) -> Result<DagPlanConfig, Error> {
    let invalid = |msg: &'static str| Error::new(ErrorCode::ProtocolError, msg);
    let shard_count = take_be_u32(r).ok_or_else(|| invalid("invalid DAG config"))? as usize;
    let broadcast_threshold_bytes = take_be_u64(r).ok_or_else(|| invalid("invalid DAG config"))?;
    let join_mode = match take_byte(r).ok_or_else(|| invalid("invalid DAG config"))? {
        0 => DagJoinMode::Auto,
        1 => DagJoinMode::Shuffle,
        2 => DagJoinMode::Broadcast,
        _ => return Err(invalid("invalid DAG join mode")),
    };
    let group_by_mode = match take_byte(r).ok_or_else(|| invalid("invalid DAG config"))? {
        0 => DagGroupByMode::Auto,
        1 => DagGroupByMode::Shuffle,
        _ => return Err(invalid("invalid DAG group_by mode")),
    };
    let opt_flags = take_byte(r).ok_or_else(|| invalid("invalid DAG optimizer flags"))?;
    let runtime_filter_max_bytes =
        take_be_u64(r).ok_or_else(|| invalid("invalid DAG runtime_filter_max_bytes"))?;
    Ok(DagPlanConfig {
        shard_count,
        broadcast_threshold_bytes,
        join_mode,
        group_by_mode,
        optimizer: PlannerSettings {
            enable_cbo: (opt_flags & (1 << 0)) != 0,
            enable_join_reordering: (opt_flags & (1 << 1)) != 0,
            enable_runtime_bloom_filters: (opt_flags & (1 << 2)) != 0,
            runtime_filter_max_bytes,
            read_merged_final: (opt_flags & (1 << 3)) != 0,
        },
    })
}

/** Send a [`REQUEST_DAG_STAGE_SCATTER`] frame launching an intermediate DAG stage on a worker. */
pub fn write_dag_stage_scatter_with_limit(
    writer: &mut impl Write,
    req: &DagStageScatterRequest,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(req.sql.len() + 256);
    payload.push(REQUEST_DAG_STAGE_SCATTER);
    payload.extend_from_slice(&req.exchange_id.to_be_bytes());
    payload.extend_from_slice(&req.stage_id.to_be_bytes());
    payload.extend_from_slice(&req.catalog_version.to_be_bytes());
    payload.extend_from_slice(&req.plan_fingerprint.to_be_bytes());
    push_short_str(&mut payload, &req.sender_id);
    push_short_str(&mut payload, &req.current_db);
    push_long_str(&mut payload, &req.sql);
    append_query_params(&mut payload, &req.params)?;
    append_cluster_stats(&mut payload, &req.cluster_stats);
    append_dag_config(&mut payload, &req.dag_config);
    payload.push(match req.compression {
        WireCompression::None => 0u8,
        WireCompression::Lz4 => 1u8,
        WireCompression::Zstd => 2u8,
    });
    payload.extend_from_slice(&(req.consumed_inputs.len() as u16).to_be_bytes());
    for &idx in &req.consumed_inputs {
        payload.extend_from_slice(&idx.to_be_bytes());
    }
    payload.extend_from_slice(&(req.outputs.len() as u16).to_be_bytes());
    for out in &req.outputs {
        payload.extend_from_slice(&out.input_idx.to_be_bytes());
        match &out.mode {
            ShuffleMode::Broadcast => payload.push(0),
            ShuffleMode::HashPartition {
                key_columns,
                key_collations,
                null_policy,
            } => {
                payload.push(1);
                payload.extend_from_slice(&(key_columns.len() as u32).to_be_bytes());
                for &c in key_columns {
                    payload.extend_from_slice(&(c as u32).to_be_bytes());
                }
                payload.extend_from_slice(&(key_collations.len() as u32).to_be_bytes());
                for &coll in key_collations {
                    let name = coordinator_types::collation_name(coll).unwrap_or_default();
                    push_short_str(&mut payload, &name);
                }
                match *null_policy {
                    NullKeyPolicy::HashNull => payload.push(0),
                    NullKeyPolicy::DropNull => payload.push(1),
                    NullKeyPolicy::KeepLocal(bucket) => {
                        payload.push(2);
                        payload.extend_from_slice(&(bucket as u32).to_be_bytes());
                    }
                }
            }
        }
        payload.extend_from_slice(&(out.target_shard_ids.len() as u32).to_be_bytes());
        for id in &out.target_shard_ids {
            push_short_str(&mut payload, id);
        }
        match out.emit_columns {
            Some(n) => {
                payload.push(1);
                payload.extend_from_slice(&(n as u32).to_be_bytes());
            }
            None => payload.push(0),
        }
    }
    append_settings(&mut payload, &req.settings)?;
    match req.gtx_id {
        Some(gtx_id) => {
            payload.push(1);
            payload.extend_from_slice(&gtx_id.to_be_bytes());
        }
        None => payload.push(0),
    }
    append_execution_identity(&mut payload, req.identity.as_ref());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_SHUFFLE_PUSH`] frame carrying one compressed columnar wire block. */
pub fn write_shuffle_push_with_limit(
    writer: &mut impl Write,
    exchange_id: u128,
    input_idx: u16,
    wire_bytes: &[u8],
    max_message: usize,
) -> io::Result<()> {
    let mut header = [0u8; 19];
    header[0] = REQUEST_SHUFFLE_PUSH;
    header[1..17].copy_from_slice(&exchange_id.to_be_bytes());
    header[17..19].copy_from_slice(&input_idx.to_be_bytes());
    write_parts(
        writer,
        &[&header, wire_bytes],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_SHUFFLE_EOF`] frame signaling end-of-stream from `sender_id`. */
pub fn write_shuffle_eof_with_limit(
    writer: &mut impl Write,
    exchange_id: u128,
    input_idx: u16,
    sender_id: &str,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(21 + sender_id.len());
    payload.push(REQUEST_SHUFFLE_EOF);
    payload.extend_from_slice(&exchange_id.to_be_bytes());
    payload.extend_from_slice(&input_idx.to_be_bytes());
    push_short_str(&mut payload, sender_id);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_DAG_STAGE_STREAM`] frame running a final DAG stage and streaming blocks. */
pub fn write_dag_stage_stream_with_limit(
    writer: &mut impl Write,
    req: &DagStageStreamRequest,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(req.sql.len() + 256);
    payload.push(REQUEST_DAG_STAGE_STREAM);
    payload.extend_from_slice(&req.exchange_id.to_be_bytes());
    payload.extend_from_slice(&req.stage_id.to_be_bytes());
    payload.extend_from_slice(&req.catalog_version.to_be_bytes());
    payload.extend_from_slice(&req.plan_fingerprint.to_be_bytes());
    push_short_str(&mut payload, &req.current_db);
    push_long_str(&mut payload, &req.sql);
    append_query_params(&mut payload, &req.params)?;
    append_cluster_stats(&mut payload, &req.cluster_stats);
    append_dag_config(&mut payload, &req.dag_config);
    payload.extend_from_slice(&(req.consumed_inputs.len() as u16).to_be_bytes());
    for &idx in &req.consumed_inputs {
        payload.extend_from_slice(&idx.to_be_bytes());
    }
    append_settings(&mut payload, &req.settings)?;
    match req.gtx_id {
        Some(gtx_id) => {
            payload.push(1);
            payload.extend_from_slice(&gtx_id.to_be_bytes());
        }
        None => payload.push(0),
    }
    append_execution_identity(&mut payload, req.identity.as_ref());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_TX_BEGIN`] frame enlisting a participant transaction for `gtx_id`. */
pub fn write_tx_begin_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    read_only: bool,
    current_db: &str,
    idle_timeout_ms: u64,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(28 + current_db.len());
    payload.push(REQUEST_TX_BEGIN);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    payload.push(u8::from(read_only));
    push_short_str(&mut payload, current_db);
    payload.extend_from_slice(&idle_timeout_ms.to_be_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_TX_QUERY`] frame executing `sql` inside participant transaction `gtx_id`. */
pub fn write_tx_query_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    current_db: &str,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(48 + current_db.len() + sql.len());
    payload.push(REQUEST_TX_QUERY);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    push_short_str(&mut payload, current_db);
    push_long_str(&mut payload, sql);
    append_settings(&mut payload, settings)?;
    append_execution_identity(&mut payload, identity);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_TX_QUERY_STREAM`] frame streaming `sql` inside participant transaction `gtx_id`. */
pub fn write_tx_query_stream_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    current_db: &str,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(48 + current_db.len() + sql.len());
    payload.push(REQUEST_TX_QUERY_STREAM);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    push_short_str(&mut payload, current_db);
    push_long_str(&mut payload, sql);
    append_settings(&mut payload, settings)?;
    append_execution_identity(&mut payload, identity);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_TX_INSERT`] frame starting a streaming `INSERT` inside `gtx_id`. */
#[allow(clippy::too_many_arguments)]
pub fn write_tx_insert_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    current_db: &str,
    prefix: &str,
    format: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(48 + current_db.len() + prefix.len() + format.len());
    payload.push(REQUEST_TX_INSERT);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    push_short_str(&mut payload, current_db);
    push_long_str(&mut payload, prefix);
    push_short_str(&mut payload, format);
    append_settings(&mut payload, settings)?;
    append_execution_identity(&mut payload, identity);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_TX_SAVEPOINT`] frame inside `gtx_id`. */
pub fn write_tx_savepoint_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    op: TxSavepointOp,
    name: &str,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(20 + name.len());
    payload.push(REQUEST_TX_SAVEPOINT);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    payload.push(op.code());
    push_short_str(&mut payload, name);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_TX_PREPARE`] frame for Phase 1 of distributed 2PC. */
pub fn write_tx_prepare_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    timeout_ms: u64,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(25);
    payload.push(REQUEST_TX_PREPARE);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    payload.extend_from_slice(&timeout_ms.to_be_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_TX_COMMIT`] frame for Phase 3 (or 1PC) of distributed 2PC. */
pub fn write_tx_commit_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(17);
    payload.push(REQUEST_TX_COMMIT);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_TX_ABORT`] frame aborting participant transaction `gtx_id`. */
pub fn write_tx_abort_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(17);
    payload.push(REQUEST_TX_ABORT);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Encode a successful [`REQUEST_TX_PREPARE`] response payload (`STATUS_OK` + `dirty` flag byte). */
pub fn tx_prepare_response(dirty: bool) -> Vec<u8> {
    vec![STATUS_OK, u8::from(dirty)]
}

/** Decode a [`REQUEST_TX_PREPARE`] response payload (`Ok(dirty)` or server error). */
pub fn decode_tx_prepare_response(payload: &[u8]) -> Result<bool, Error> {
    match payload.first().copied() {
        Some(STATUS_OK) if payload.len() == 2 => Ok(payload[1] != 0),
        Some(STATUS_ERROR) => {
            if let Some((code_num, text)) = decode_error(&payload[1..]) {
                let code = ErrorCode::from_number(code_num).unwrap_or(ErrorCode::InternalError);
                let message = text
                    .strip_prefix("CoordinatorDB::Exception [")
                    .and_then(|rest| rest.split_once("]: ").map(|(_, msg)| msg))
                    .unwrap_or(text);
                Err(Error::new(code, message.to_owned()))
            } else {
                Err(Error::new(
                    ErrorCode::ProtocolError,
                    "invalid distributed tx prepare error response",
                ))
            }
        }
        _ => Err(Error::new(
            ErrorCode::ProtocolError,
            "invalid distributed tx prepare response",
        )),
    }
}

/** Send a [`REQUEST_BACKUP_SHARD`] frame executing one shard's portion of a cluster backup. */
pub fn write_backup_shard_with_limit(
    writer: &mut impl Write,
    req: &ShardBackupRequest,
    max_message: usize,
) -> io::Result<()> {
    let json = serde_json::to_vec(req)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;
    let kind = [REQUEST_BACKUP_SHARD];
    write_parts(
        writer,
        &[&kind, &json],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_RESTORE_SHARD`] frame executing one shard's portion of a cluster restore. */
pub fn write_restore_shard_with_limit(
    writer: &mut impl Write,
    req: &ShardRestoreRequest,
    max_message: usize,
) -> io::Result<()> {
    let json = serde_json::to_vec(req)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;
    let kind = [REQUEST_RESTORE_SHARD];
    write_parts(
        writer,
        &[&kind, &json],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_KILL_BACKUP`] frame cancelling an active backup/restore job on a shard. */
pub fn write_kill_backup_with_limit(
    writer: &mut impl Write,
    backup_id: &str,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(3 + backup_id.len());
    payload.push(REQUEST_KILL_BACKUP);
    push_short_str(&mut payload, backup_id);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Encode a successful [`REQUEST_BACKUP_SHARD`] JSON response payload. */
pub fn backup_shard_response(
    report: &ShardBackupResult,
    max_message: usize,
) -> Result<Vec<u8>, Error> {
    let json = serde_json::to_vec(report)
        .map_err(|err| Error::internal(format!("failed encoding shard backup response: {err}")))?;
    if 1 + json.len() > max_message {
        return Err(Error::new(
            ErrorCode::ResponseTooLarge,
            result_too_large(max_message),
        ));
    }
    let mut payload = Vec::with_capacity(1 + json.len());
    payload.push(STATUS_OK);
    payload.extend_from_slice(&json);
    Ok(payload)
}

/** Decode a [`REQUEST_BACKUP_SHARD`] JSON response payload (`Ok(report)` or server error). */
pub fn decode_backup_shard_response(payload: &[u8]) -> Result<ShardBackupResult, Error> {
    match payload.first().copied() {
        Some(STATUS_OK) => serde_json::from_slice(&payload[1..]).map_err(|err| {
            Error::new(
                ErrorCode::ProtocolError,
                format!("invalid shard backup response payload: {err}"),
            )
        }),
        Some(STATUS_ERROR) => Err(decode_wire_error(&payload[1..], "shard backup")),
        _ => Err(Error::new(
            ErrorCode::ProtocolError,
            "invalid shard backup response",
        )),
    }
}

/** Encode a successful [`REQUEST_RESTORE_SHARD`] JSON response payload. */
pub fn restore_shard_response(
    report: &ShardRestoreResult,
    max_message: usize,
) -> Result<Vec<u8>, Error> {
    let json = serde_json::to_vec(report)
        .map_err(|err| Error::internal(format!("failed encoding shard restore response: {err}")))?;
    if 1 + json.len() > max_message {
        return Err(Error::new(
            ErrorCode::ResponseTooLarge,
            result_too_large(max_message),
        ));
    }
    let mut payload = Vec::with_capacity(1 + json.len());
    payload.push(STATUS_OK);
    payload.extend_from_slice(&json);
    Ok(payload)
}

/** Decode a [`REQUEST_RESTORE_SHARD`] JSON response payload (`Ok(report)` or server error). */
pub fn decode_restore_shard_response(payload: &[u8]) -> Result<ShardRestoreResult, Error> {
    match payload.first().copied() {
        Some(STATUS_OK) => serde_json::from_slice(&payload[1..]).map_err(|err| {
            Error::new(
                ErrorCode::ProtocolError,
                format!("invalid shard restore response payload: {err}"),
            )
        }),
        Some(STATUS_ERROR) => Err(decode_wire_error(&payload[1..], "shard restore")),
        _ => Err(Error::new(
            ErrorCode::ProtocolError,
            "invalid shard restore response",
        )),
    }
}

/** Encode a successful [`REQUEST_KILL_BACKUP`] response (`STATUS_OK` + `cancelled` byte). */
pub fn kill_backup_response(cancelled: bool) -> Vec<u8> {
    vec![STATUS_OK, u8::from(cancelled)]
}

/** Decode a [`REQUEST_KILL_BACKUP`] response (`Ok(cancelled)` or server error). */
pub fn decode_kill_backup_response(payload: &[u8]) -> Result<bool, Error> {
    match payload.first().copied() {
        Some(STATUS_OK) if payload.len() == 2 => Ok(payload[1] != 0),
        Some(STATUS_ERROR) => Err(decode_wire_error(&payload[1..], "kill backup")),
        _ => Err(Error::new(
            ErrorCode::ProtocolError,
            "invalid kill backup response",
        )),
    }
}

/** Encode a [`WireCompression`] discriminant for inter-node wire headers. */
const fn wire_compression_code(compression: WireCompression) -> u8 {
    match compression {
        WireCompression::None => 0,
        WireCompression::Lz4 => 1,
        WireCompression::Zstd => 2,
    }
}

/** Decode a [`WireCompression`] discriminant from an inter-node wire header. */
const fn wire_compression_from_code(code: u8) -> Option<WireCompression> {
    match code {
        0 => Some(WireCompression::None),
        1 => Some(WireCompression::Lz4),
        2 => Some(WireCompression::Zstd),
        _ => None,
    }
}

/** Wire JSON header carried inside [`REQUEST_SEARCH_SCATTER`] before the typed settings tail. */
#[derive(Debug, Clone, Serialize, Deserialize)]
struct WireSearchScatterHeader {
    database: String,
    table: String,
    user: String,
    catalog_version: u64,
    branches: Vec<SearchScatterBranch>,
    #[serde(default)]
    bm25_global_stats: Option<Vec<Bm25GlobalStatsEntry>>,
    pin_snapshot: bool,
    snapshot_ttl_ms: u64,
    compression: u8,
}

/**
 * Validate [`SearchTermStatsRequest`] safety bounds against OOM DoS before allocating or
 * transmitting a frame.
 *
 * # Errors
 *
 * Returns [`ErrorCode::InvalidArgument`] when `probes.len() > MAX_SEARCH_BRANCHES` or any
 * query exceeds [`MAX_SEARCH_PROBE_QUERY_BYTES`].
 */
fn validate_search_term_stats_request(req: &SearchTermStatsRequest) -> Result<(), Error> {
    if req.probes.len() > MAX_SEARCH_BRANCHES {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "search term stats probe count {} exceeds maximum {MAX_SEARCH_BRANCHES}",
                req.probes.len()
            ),
        ));
    }
    for probe in &req.probes {
        if probe.query.len() > MAX_SEARCH_PROBE_QUERY_BYTES {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "search term stats query length {} exceeds maximum {MAX_SEARCH_PROBE_QUERY_BYTES} bytes",
                    probe.query.len()
                ),
            ));
        }
    }
    Ok(())
}

/**
 * Send a [`REQUEST_SEARCH_TERM_STATS`] frame requesting shard-local BM25 corpus statistics.
 *
 * # Errors
 *
 * Returns [`io::ErrorKind::InvalidInput`] wrapping [`ErrorCode::InvalidArgument`] when safety
 * bounds are exceeded or [`ErrorCode::RequestTooLarge`] when the frame exceeds `max_message`.
 */
pub fn write_search_term_stats_with_limit(
    writer: &mut impl Write,
    req: &SearchTermStatsRequest,
    max_message: usize,
) -> io::Result<()> {
    validate_search_term_stats_request(req)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
    let json = serde_json::to_vec(req)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;
    let kind = [REQUEST_SEARCH_TERM_STATS];
    write_parts(
        writer,
        &[&kind, &json],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/**
 * Encode a successful [`REQUEST_SEARCH_TERM_STATS`] JSON response payload (`[STATUS_OK][json]`).
 *
 * # Errors
 *
 * Returns [`ErrorCode::ResponseTooLarge`] when the payload exceeds `max_message`, or
 * [`ErrorCode::InternalError`] when JSON serialization or response bounds fail.
 */
pub fn search_term_stats_response(
    resp: &SearchTermStatsResponse,
    max_message: usize,
) -> Result<Vec<u8>, Error> {
    if resp.stats.len() > MAX_SEARCH_BRANCHES {
        return Err(Error::internal(format!(
            "search term stats response count {} exceeds maximum {MAX_SEARCH_BRANCHES}",
            resp.stats.len()
        )));
    }
    let json = serde_json::to_vec(resp).map_err(|err| {
        Error::internal(format!("failed encoding search term stats response: {err}"))
    })?;
    if 1 + json.len() > max_message {
        return Err(Error::new(
            ErrorCode::ResponseTooLarge,
            result_too_large(max_message),
        ));
    }
    let mut payload = Vec::with_capacity(1 + json.len());
    payload.push(STATUS_OK);
    payload.extend_from_slice(&json);
    Ok(payload)
}

/**
 * Decode a [`REQUEST_SEARCH_TERM_STATS`] response payload (`Ok(response)` or server error).
 *
 * Enforces [`MAX_SEARCH_BRANCHES`] and [`MAX_TERM_STATS_TERMS`] against malformed peer frames.
 *
 * # Errors
 *
 * Returns the server's error on [`STATUS_ERROR`], or [`ErrorCode::ProtocolError`] when the
 * response payload is truncated, malformed, or exceeds protocol bounds.
 */
pub fn decode_search_term_stats_response(payload: &[u8]) -> Result<SearchTermStatsResponse, Error> {
    match payload.first().copied() {
        Some(STATUS_OK) => {
            let resp: SearchTermStatsResponse =
                serde_json::from_slice(&payload[1..]).map_err(|err| {
                    Error::new(
                        ErrorCode::ProtocolError,
                        format!("invalid search term stats response payload: {err}"),
                    )
                })?;
            if resp.stats.len() > MAX_SEARCH_BRANCHES {
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!(
                        "search term stats response count {} exceeds maximum {MAX_SEARCH_BRANCHES}",
                        resp.stats.len()
                    ),
                ));
            }
            for dto in resp.stats.iter().flatten() {
                if dto.term_doc_freqs.len() > MAX_TERM_STATS_TERMS {
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!(
                            "search term stats term count {} exceeds maximum {MAX_TERM_STATS_TERMS}",
                            dto.term_doc_freqs.len()
                        ),
                    ));
                }
            }
            Ok(resp)
        }
        Some(STATUS_ERROR) => Err(decode_wire_error(&payload[1..], "search term stats")),
        _ => Err(Error::new(
            ErrorCode::ProtocolError,
            "invalid search term stats response",
        )),
    }
}

/**
 * Send a [`REQUEST_SEARCH_SCATTER`] frame (`[kind=53][u32 header_len][json(header)][settings]`).
 *
 * # Errors
 *
 * Returns [`io::ErrorKind::InvalidInput`] wrapping [`ErrorCode::InvalidArgument`] when branch
 * or global BM25 term bounds are exceeded, or [`ErrorCode::RequestTooLarge`] when the frame
 * exceeds `max_message`.
 */
pub fn write_search_scatter_with_limit(
    writer: &mut impl Write,
    req: &SearchScatterRequest,
    max_message: usize,
) -> io::Result<()> {
    if req.branches.len() > MAX_SEARCH_BRANCHES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "search scatter branch count {} exceeds maximum {MAX_SEARCH_BRANCHES}",
                    req.branches.len()
                ),
            ),
        ));
    }
    let bm25_entries = req
        .bm25_global_stats
        .as_deref()
        .map(bm25_global_stats_to_entries);
    if let Some(ref entries) = bm25_entries {
        if entries.len() > MAX_SEARCH_BRANCHES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "bm25 global stats entry count {} exceeds maximum {MAX_SEARCH_BRANCHES}",
                        entries.len()
                    ),
                ),
            ));
        }
        for entry in entries {
            if entry.stats.term_doc_freqs.len() > MAX_TERM_STATS_TERMS {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    Error::new(
                        ErrorCode::InvalidArgument,
                        format!(
                            "bm25 global stats term count {} exceeds maximum {MAX_TERM_STATS_TERMS}",
                            entry.stats.term_doc_freqs.len()
                        ),
                    ),
                ));
            }
        }
    }
    let header = WireSearchScatterHeader {
        database: req.database.clone(),
        table: req.table.clone(),
        user: req.user.clone(),
        catalog_version: req.catalog_version,
        branches: req.branches.clone(),
        bm25_global_stats: bm25_entries,
        pin_snapshot: req.pin_snapshot,
        snapshot_ttl_ms: req.snapshot_ttl_ms,
        compression: wire_compression_code(req.compression),
    };
    let header_json = serde_json::to_vec(&header)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;
    let header_len = u32::try_from(header_json.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "search scatter header too large",
        )
    })?;
    let mut payload = Vec::with_capacity(1 + 4 + header_json.len() + 48);
    payload.push(REQUEST_SEARCH_SCATTER);
    payload.extend_from_slice(&header_len.to_be_bytes());
    payload.extend_from_slice(&header_json);
    append_settings(&mut payload, &req.settings)?;
    append_execution_identity(&mut payload, req.identity.as_ref());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Build the opening frame of a [`REQUEST_SEARCH_SCATTER`] response: `[STATUS_OK][u64 token][u16 branches]`. */
pub fn search_scatter_open_response(snapshot_token: u64, branch_count: u16) -> Vec<u8> {
    let mut payload = Vec::with_capacity(11);
    payload.push(STATUS_OK);
    payload.extend_from_slice(&snapshot_token.to_be_bytes());
    payload.extend_from_slice(&branch_count.to_be_bytes());
    payload
}

/**
 * Decode the opening frame of a [`REQUEST_SEARCH_SCATTER`] response into
 * `(snapshot_token, branch_count)`.
 *
 * # Errors
 *
 * Returns the peer's error on [`STATUS_ERROR`], or [`ErrorCode::ProtocolError`] when the
 * opening frame is malformed or announces more than [`MAX_SEARCH_BRANCHES`] branches.
 */
pub fn decode_search_scatter_open(payload: &[u8]) -> Result<(u64, u16), Error> {
    match payload.first().copied() {
        Some(STATUS_OK) if payload.len() == 11 => {
            let token = u64::from_be_bytes(payload[1..9].try_into().expect("8 bytes"));
            let branch_count = u16::from_be_bytes(payload[9..11].try_into().expect("2 bytes"));
            if usize::from(branch_count) > MAX_SEARCH_BRANCHES {
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!(
                        "search scatter response branch count {branch_count} exceeds maximum {MAX_SEARCH_BRANCHES}"
                    ),
                ));
            }
            Ok((token, branch_count))
        }
        Some(STATUS_ERROR) => Err(decode_wire_error(&payload[1..], "search scatter")),
        _ => Err(Error::new(
            ErrorCode::ProtocolError,
            "invalid search scatter opening response",
        )),
    }
}

/**
 * Build one per-branch header frame for [`REQUEST_SEARCH_SCATTER`]:
 * `[STATUS_STREAM_HEADER][u16 branch_id][u8 has_row_locator][varint col_count][(name, type)...]`.
 *
 * # Errors
 *
 * Returns [`ErrorCode::ResponseTooLarge`] when the header exceeds `max_message`, or
 * [`ErrorCode::InternalError`] when `columns.len() != types.len()`.
 */
pub fn search_scatter_branch_header_response(
    branch_id: u16,
    has_row_locator: bool,
    columns: &[String],
    types: &[DataType],
    max_message: usize,
) -> Result<Vec<u8>, Error> {
    if types.len() != columns.len() {
        return Err(Error::internal(format!(
            "a search scatter branch header of {} columns has {} types",
            columns.len(),
            types.len()
        )));
    }
    let names: Vec<String> = types.iter().map(DataType::to_string).collect();
    let mut payload = Vec::with_capacity(64);
    payload.push(STATUS_STREAM_HEADER);
    payload.extend_from_slice(&branch_id.to_be_bytes());
    payload.push(u8::from(has_row_locator));
    write_varint(columns.len() as u64, &mut payload);
    for (name, ty) in columns.iter().zip(&names) {
        write_varint(name.len() as u64, &mut payload);
        payload.extend_from_slice(name.as_bytes());
        write_varint(ty.len() as u64, &mut payload);
        payload.extend_from_slice(ty.as_bytes());
    }
    if payload.len() > max_message {
        return Err(Error::new(
            ErrorCode::ResponseTooLarge,
            result_too_large(max_message),
        ));
    }
    Ok(payload)
}

/**
 * Decode the body after [`STATUS_STREAM_HEADER`] of one [`REQUEST_SEARCH_SCATTER`] branch
 * header frame into `(branch_id, has_row_locator, columns, types)`.
 */
pub fn decode_search_scatter_branch_header(
    body: &[u8],
) -> Option<(u16, bool, Vec<String>, Vec<DataType>)> {
    let (id_bytes, rest) = body.split_first_chunk::<2>()?;
    let (&locator_flag, rest) = rest.split_first()?;
    if locator_flag > 1 {
        return None;
    }
    let (columns, types) = decode_stream_header(rest)?;
    Some((
        u16::from_be_bytes(*id_bytes),
        locator_flag != 0,
        columns,
        types,
    ))
}

/**
 * Send a compact binary [`REQUEST_FETCH_BY_LOCATOR`] frame:
 * `[kind=54][u64 snapshot_token][u8 release_snapshot][u8 compression][u16 col_count][u32 col * N][u32 locator_count][(u64 container, u64 row) * M]`.
 *
 * # Errors
 *
 * Returns [`io::ErrorKind::InvalidInput`] wrapping [`ErrorCode::InvalidArgument`] when
 * `columns.len() > MAX_TWO_PHASE_FETCH_COLUMNS` or `locators.len() > MAX_TWO_PHASE_FETCH_ROWS`,
 * or [`ErrorCode::RequestTooLarge`] when the encoded payload exceeds `max_message`.
 */
pub fn write_fetch_by_locator_with_limit(
    writer: &mut impl Write,
    req: &FetchByLocatorRequest,
    max_message: usize,
) -> io::Result<()> {
    if req.columns.len() > MAX_TWO_PHASE_FETCH_COLUMNS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "locator fetch column count {} exceeds maximum {MAX_TWO_PHASE_FETCH_COLUMNS}",
                    req.columns.len()
                ),
            ),
        ));
    }
    if req.locators.len() > MAX_TWO_PHASE_FETCH_ROWS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "locator fetch row count {} exceeds maximum {MAX_TWO_PHASE_FETCH_ROWS}",
                    req.locators.len()
                ),
            ),
        ));
    }
    let col_count = u16::try_from(req.columns.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many fetch columns"))?;
    let locator_count = u32::try_from(req.locators.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many fetch locators"))?;
    let total_len = 1 + 8 + 1 + 1 + 2 + req.columns.len() * 4 + 4 + req.locators.len() * 16;
    if total_len > max_message {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            Error::new(ErrorCode::RequestTooLarge, frame_too_large(max_message)),
        ));
    }
    let mut payload = Vec::with_capacity(total_len);
    payload.push(REQUEST_FETCH_BY_LOCATOR);
    payload.extend_from_slice(&req.snapshot_token.to_be_bytes());
    payload.push(u8::from(req.release_snapshot));
    payload.push(wire_compression_code(req.compression));
    payload.extend_from_slice(&col_count.to_be_bytes());
    for &col in &req.columns {
        payload.extend_from_slice(&col.to_be_bytes());
    }
    payload.extend_from_slice(&locator_count.to_be_bytes());
    for locator in &req.locators {
        payload.extend_from_slice(&locator.container.to_be_bytes());
        payload.extend_from_slice(&locator.row.to_be_bytes());
    }
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/**
 * Send a [`REQUEST_SEARCH_RELEASE_SNAPSHOT`] frame (`[kind=55][u64 snapshot_token]`) to
 * idempotently release an unused pinned search snapshot lease on a worker shard.
 */
pub fn write_search_release_snapshot_with_limit(
    writer: &mut impl Write,
    snapshot_token: u64,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = [0u8; 9];
    payload[0] = REQUEST_SEARCH_RELEASE_SNAPSHOT;
    payload[1..9].copy_from_slice(&snapshot_token.to_be_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

fn decode_wire_error(body: &[u8], context: &str) -> Error {
    if let Some((code_num, text)) = decode_error(body) {
        let code = ErrorCode::from_number(code_num).unwrap_or(ErrorCode::InternalError);
        let message = text
            .strip_prefix("CoordinatorDB::Exception [")
            .and_then(|rest| rest.split_once("]: ").map(|(_, msg)| msg))
            .unwrap_or(text);
        Error::new(code, message.to_owned())
    } else {
        Error::new(
            ErrorCode::ProtocolError,
            format!("invalid {context} error response"),
        )
    }
}

/** Send a [`REQUEST_SHUFFLE_ABORT`] frame tearing down `exchange_id` on a worker. */
pub fn write_shuffle_abort_with_limit(
    writer: &mut impl Write,
    exchange_id: u128,
    reason: &str,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(19 + reason.len());
    payload.push(REQUEST_SHUFFLE_ABORT);
    payload.extend_from_slice(&exchange_id.to_be_bytes());
    push_short_str(&mut payload, reason);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

fn take_u8(input: &mut &[u8]) -> Option<u8> {
    let (&byte, rest) = input.split_first()?;
    *input = rest;
    Some(byte)
}

fn take_be_u64(input: &mut &[u8]) -> Option<u64> {
    let (bytes, rest) = input.split_first_chunk::<8>()?;
    *input = rest;
    Some(u64::from_be_bytes(*bytes))
}

fn take_be_u128(input: &mut &[u8]) -> Option<u128> {
    let (bytes, rest) = input.split_first_chunk::<16>()?;
    *input = rest;
    Some(u128::from_be_bytes(*bytes))
}

fn take_str_ref<'a>(input: &mut &'a [u8]) -> Option<&'a str> {
    let (len_bytes, rest) = input.split_first_chunk::<2>()?;
    let len = usize::from(u16::from_be_bytes(*len_bytes));
    let (str_bytes, tail) = rest.split_at_checked(len)?;
    *input = tail;
    std::str::from_utf8(str_bytes).ok()
}

/**
 * Send a [`REQUEST_COMPLETE`] frame for the word that ends at byte offset `cursor`
 * of `text`.
 *
 * # Errors
 *
 * [`io::ErrorKind::InvalidInput`] wrapping [`ErrorCode::RequestTooLarge`] when the
 * payload (5 bytes + `text`) exceeds [`MAX_FRAME`]; nothing is written then.
 * Otherwise the writer's errors.
 *
 * # Examples
 *
 * ```text
 * write_completion_request(&mut stream, "SELECT * FROM us", 16)?;
 * // 00 00 00 15  01 00 00 00 10 "SELECT * FROM us"
 * ```
 */
#[cfg(test)]
pub fn write_completion_request(
    writer: &mut impl Write,
    text: &str,
    cursor: usize,
) -> io::Result<()> {
    write_completion_request_with_limit(writer, text, cursor, MAX_FRAME)
}

/** [`write_completion_request`] with `max_message` as the payload ceiling. */
pub fn write_completion_request_with_limit(
    writer: &mut impl Write,
    text: &str,
    cursor: usize,
    max_message: usize,
) -> io::Result<()> {
    // A text that fits in a frame has a length below 2^32, so any valid cursor fits
    // in u32; a larger one is rejected by the size check below together with `text`.
    let cursor = u32::try_from(cursor).unwrap_or(u32::MAX).to_be_bytes();
    write_parts(
        writer,
        &[&[REQUEST_COMPLETE], &cursor, text.as_bytes()],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_HISTORY_LOAD`] frame asking for at most `limit` newest entries. */
pub fn write_history_load_with_limit(
    writer: &mut impl Write,
    limit: usize,
    max_message: usize,
) -> io::Result<()> {
    let limit = u32::try_from(limit).unwrap_or(u32::MAX).to_be_bytes();
    write_parts(
        writer,
        &[&[REQUEST_HISTORY_LOAD], &limit],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/**
 * Send a [`REQUEST_HISTORY_APPEND`] frame with `entries` in chronological order.
 *
 * # Errors
 *
 * [`io::ErrorKind::InvalidInput`] wrapping [`ErrorCode::RequestTooLarge`] when the
 * encoded payload exceeds `max_message`; nothing is written then.
 */
pub fn write_history_append_with_limit(
    writer: &mut impl Write,
    entries: &[String],
    max_message: usize,
) -> io::Result<()> {
    let total = 1usize
        .saturating_add(4)
        .saturating_add(entries.iter().map(|e| 4usize.saturating_add(e.len())).sum());
    if total > max_message {
        let error = Error::new(ErrorCode::RequestTooLarge, frame_too_large(max_message));
        return Err(io::Error::new(io::ErrorKind::InvalidInput, error));
    }
    let count = u32::try_from(entries.len()).unwrap_or(u32::MAX);
    let mut payload = Vec::with_capacity(total);
    payload.push(REQUEST_HISTORY_APPEND);
    payload.extend_from_slice(&count.to_be_bytes());
    for entry in entries {
        payload.extend_from_slice(&(entry.len() as u32).to_be_bytes());
        payload.extend_from_slice(entry.as_bytes());
    }
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/**
 * Write one frame whose payload is the concatenation of `parts`, and flush it.
 *
 * The header and the parts go out in one vectored write, so a small frame leaves
 * as a single TCP segment even with `TCP_NODELAY` set, and no part is copied.
 *
 * # Parameters
 *
 * * `too_large` - the code of the error for a payload over the limit:
 *   [`ErrorCode::RequestTooLarge`] for a request, [`ErrorCode::ResponseTooLarge`]
 *   for a response.
 *
 * # Errors
 *
 * * [`io::ErrorKind::InvalidInput`] wrapping the `too_large` error - the payload is
 *   longer than [`MAX_FRAME`]; nothing is written. `Error::from` gives the code back.
 * * [`io::ErrorKind::WriteZero`] - the writer stopped accepting bytes.
 * * Any other error of `writer` (for a socket: `BrokenPipe`, `ConnectionReset`, ...).
 */
fn write_parts(
    writer: &mut impl Write,
    parts: &[&[u8]],
    too_large: ErrorCode,
    max_message: usize,
) -> io::Result<()> {
    let length: usize = parts.iter().map(|part| part.len()).sum();
    if length > max_message {
        let error = Error::new(too_large, frame_too_large(max_message));
        return Err(io::Error::new(io::ErrorKind::InvalidInput, error));
    }
    // Configured limits fit in u32, so the cast is lossless after the check above.
    let header = (length as u32).to_be_bytes();
    // The header plus at most three parts (kind, cursor or version, text): no
    // allocation.
    debug_assert!(parts.len() <= 5, "write_parts takes at most five parts");
    let mut slices = [IoSlice::new(&[]); 6];
    slices[0] = IoSlice::new(&header);
    for (slice, part) in slices[1..].iter_mut().zip(parts) {
        *slice = IoSlice::new(part);
    }
    let mut slices = &mut slices[..=parts.len()];
    while !slices.is_empty() {
        match writer.write_vectored(slices) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(written) => IoSlice::advance_slices(&mut slices, written),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    writer.flush()
}

/**
 * Read one frame and return its payload.
 *
 * # Returns
 *
 * `Some(payload)` for a whole frame, or `None` when the peer closed the connection
 * before the first byte of a frame (a clean disconnect).
 *
 * # Errors
 *
 * * [`io::ErrorKind::UnexpectedEof`] - the connection closed in the middle of a frame.
 * * [`io::ErrorKind::InvalidData`] wrapping an [`ErrorCode::ProtocolError`] - the
 *   header announces more than [`MAX_FRAME`] bytes; the payload is not read.
 *   `Error::from` gives the code back.
 * * Any other error of `reader` (for a socket: `ConnectionReset`, a timeout, ...).
 *
 * # Examples
 *
 * ```text
 * while let Some(request) = read_frame(&mut stream)? {
 *     // handle one request
 * }
 * // the peer disconnected
 * ```
 */
pub fn read_frame(reader: &mut impl Read) -> io::Result<Option<Vec<u8>>> {
    read_frame_with_limit(reader, MAX_FRAME)
}

/** Asynchronous [`read_frame_with_limit`] returning `Ok(None)` on clean EOF before the header. */
pub async fn read_frame_with_limit_async(
    reader: &mut (impl AsyncRead + Unpin),
    max_message: usize,
) -> io::Result<Option<Vec<u8>>> {
    let mut header = [0u8; 4];
    let mut filled = 0usize;
    while filled < header.len() {
        match reader.read(&mut header[filled..]).await {
            Ok(0) if filled == 0 => return Ok(None),
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(read) => filled += read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    let length = u32::from_be_bytes(header) as usize;
    if length > max_message {
        let error = Error::new(ErrorCode::ProtocolError, frame_too_large(max_message));
        return Err(io::Error::new(io::ErrorKind::InvalidData, error));
    }
    // Grow `payload` incrementally in bounded chunks so a stalled peer sending only a
    // 4-byte length prefix cannot pin `max_message` bytes of heap memory per connection.
    const FRAME_READ_CHUNK: usize = 64 * 1024;
    let mut payload = Vec::with_capacity(length.min(FRAME_READ_CHUNK));
    while payload.len() < length {
        let step = (length - payload.len()).min(FRAME_READ_CHUNK);
        let start = payload.len();
        payload.resize(start + step, 0);
        reader.read_exact(&mut payload[start..start + step]).await?;
    }
    Ok(Some(payload))
}

/** [`read_frame`] with `max_message` as the payload ceiling. */
pub fn read_frame_with_limit(
    reader: &mut impl Read,
    max_message: usize,
) -> io::Result<Option<Vec<u8>>> {
    let mut header = [0; 4];
    let mut filled = 0;
    // A hand-rolled loop instead of `read_exact`: EOF before the first header byte is
    // a clean disconnect, while EOF after it is a torn frame.
    while filled < header.len() {
        match reader.read(&mut header[filled..]) {
            Ok(0) if filled == 0 => return Ok(None),
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(read) => filled += read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    let length = u32::from_be_bytes(header) as usize;
    if length > max_message {
        let error = Error::new(ErrorCode::ProtocolError, frame_too_large(max_message));
        return Err(io::Error::new(io::ErrorKind::InvalidData, error));
    }
    const FRAME_READ_CHUNK: usize = 64 * 1024;
    let mut payload = Vec::with_capacity(length.min(FRAME_READ_CHUNK));
    while payload.len() < length {
        let step = (length - payload.len()).min(FRAME_READ_CHUNK);
        let start = payload.len();
        payload.resize(start + step, 0);
        reader.read_exact(&mut payload[start..start + step])?;
    }
    Ok(Some(payload))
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
            let (settings, body) = decode_query_settings(body)?;
            Ok(Request::QueryWithSettings {
                sql: text(body)?,
                settings,
            })
        }
        REQUEST_QUERY_STREAM => Ok(Request::QueryStream(text(body)?)),
        REQUEST_QUERY_STREAM_SETTINGS => {
            let (settings, body) = decode_query_settings(body)?;
            Ok(Request::QueryStreamWithSettings {
                sql: text(body)?,
                settings,
            })
        }
        REQUEST_SHARD_QUERY => {
            let mut r = body;
            let identity = decode_optional_execution_identity(&mut r)?;
            let (settings, sql_bytes) = decode_query_settings(r)?;
            Ok(Request::ShardQuery {
                sql: text(sql_bytes)?,
                settings,
                identity,
            })
        }
        REQUEST_SHARD_QUERY_STREAM => {
            let mut r = body;
            let identity = decode_optional_execution_identity(&mut r)?;
            let (settings, sql_bytes) = decode_query_settings(r)?;
            Ok(Request::ShardQueryStream {
                sql: text(sql_bytes)?,
                settings,
                identity,
            })
        }
        REQUEST_QUERY_PARAMS => {
            let (settings, mut rest) = decode_query_settings(body)?;
            let params = decode_query_params(&mut rest)?;
            let (sql_len, rest) = rest
                .split_first_chunk::<4>()
                .ok_or_else(|| invalid("invalid parameterized query request"))?;
            let sql_len = u32::from_be_bytes(*sql_len) as usize;
            let (sql_bytes, tail) = rest
                .split_at_checked(sql_len)
                .ok_or_else(|| invalid("invalid parameterized query request"))?;
            if !tail.is_empty() {
                return Err(invalid("invalid parameterized query request"));
            }
            Ok(Request::QueryParams {
                sql: text(sql_bytes)?,
                params,
                settings,
            })
        }
        REQUEST_PREPARE => {
            let mut r = body;
            let name = take_str_ref(&mut r).ok_or_else(|| invalid("invalid prepare request"))?;
            let (count_bytes, after_count) = r
                .split_first_chunk::<2>()
                .ok_or_else(|| invalid("invalid prepare request"))?;
            r = after_count;
            let count = u16::from_be_bytes(*count_bytes) as usize;
            let mut param_types = Vec::with_capacity(count.min(64));
            for _ in 0..count {
                param_types
                    .push(take_str_ref(&mut r).ok_or_else(|| invalid("invalid prepare request"))?);
            }
            Ok(Request::Prepare {
                name,
                param_types,
                sql: text(r)?,
            })
        }
        REQUEST_EXECUTE => {
            let mut r = body;
            let name = take_str_ref(&mut r).ok_or_else(|| invalid("invalid execute request"))?;
            let params = decode_query_params(&mut r)?;
            if !r.is_empty() {
                return Err(invalid("invalid execute request"));
            }
            Ok(Request::Execute { name, params })
        }
        REQUEST_DEALLOCATE => {
            let (&flag, rest) = body
                .split_first()
                .ok_or_else(|| invalid("invalid deallocate request"))?;
            match flag {
                0 => Ok(Request::Deallocate {
                    name: Some(text(rest)?),
                }),
                1 if rest.is_empty() => Ok(Request::Deallocate { name: None }),
                _ => Err(invalid("invalid deallocate request")),
            }
        }
        REQUEST_INSERT => {
            let (settings, body) = decode_query_settings(body)?;
            let (length, body) = body
                .split_first_chunk::<2>()
                .ok_or_else(|| invalid("invalid insert request"))?;
            let (format, prefix) = body
                .split_at_checked(u16::from_be_bytes(*length) as usize)
                .ok_or_else(|| invalid("invalid insert request"))?;
            Ok(Request::Insert {
                prefix: text(prefix)?,
                format: text(format)?,
                settings,
            })
        }
        REQUEST_SHARD_INSERT => {
            let mut r = body;
            let identity = decode_optional_execution_identity(&mut r)?;
            let (settings, body) = decode_query_settings(r)?;
            let (length, body) = body
                .split_first_chunk::<2>()
                .ok_or_else(|| invalid("invalid shard insert request"))?;
            let (format, prefix) = body
                .split_at_checked(u16::from_be_bytes(*length) as usize)
                .ok_or_else(|| invalid("invalid shard insert request"))?;
            Ok(Request::ShardInsert {
                prefix: text(prefix)?,
                format: text(format)?,
                settings,
                identity,
            })
        }
        REQUEST_INSERT_DATA => Ok(Request::InsertData(body)),
        REQUEST_INSERT_END if body.is_empty() => Ok(Request::InsertEnd),
        REQUEST_INSERT_END => Err(invalid("invalid insert end request")),
        REQUEST_IMPORT => Ok(Request::Import(text(body)?)),
        REQUEST_COMPLETE => {
            let (cursor, body) = body
                .split_first_chunk::<4>()
                .ok_or_else(|| invalid("invalid completion request"))?;
            let cursor = u32::from_be_bytes(*cursor) as usize;
            let text = text(body)?;
            if !text.is_char_boundary(cursor) {
                return Err(invalid("invalid completion request"));
            }
            Ok(Request::Complete { text, cursor })
        }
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
        REQUEST_REPL_HANDSHAKE => {
            let mut r = body;
            let shard_id = take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl handshake"))?;
            let primary_id =
                take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl handshake"))?;
            let epoch = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl handshake"))?;
            let head_lsn = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl handshake"))?;
            let min_lsn = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl handshake"))?;
            if !r.is_empty() {
                return Err(invalid("invalid repl handshake"));
            }
            Ok(Request::ReplHandshake {
                shard_id,
                primary_id,
                epoch,
                head_lsn,
                min_lsn,
            })
        }
        REQUEST_REPL_ENTRY => {
            let mut r = body;
            let epoch = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl entry"))?;
            let lsn = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl entry"))?;
            let flags = take_byte(&mut r).ok_or_else(|| invalid("invalid repl entry"))?;
            Ok(Request::ReplEntry {
                epoch,
                lsn,
                ack_durable: (flags & 0x01) != 0,
                has_files: (flags & 0x02) != 0,
                entry_bytes: r,
            })
        }
        REQUEST_REPL_CHUNK => {
            let mut r = body;
            let table_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid repl chunk"))?;
            let part_name = take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl chunk"))?;
            let rel_path = take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl chunk"))?;
            let offset = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl chunk"))?;
            let total_len = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl chunk"))?;
            Ok(Request::ReplChunk {
                table_id,
                part_name,
                rel_path,
                offset,
                total_len,
                data: r,
            })
        }
        REQUEST_REPL_BLOB_REF => {
            let mut r = body;
            let table_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid repl blob ref"))?;
            let part_name = take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl blob ref"))?;
            let rel_path = take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl blob ref"))?;
            Ok(Request::ReplBlobRef {
                table_id,
                part_name,
                rel_path,
                blob_ref: r,
            })
        }
        REQUEST_REPL_COMMIT => {
            let mut r = body;
            let epoch = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl commit"))?;
            let lsn = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl commit"))?;
            let ack_durable = take_byte(&mut r).ok_or_else(|| invalid("invalid repl commit"))? != 0;
            let sha256: [u8; 32] = r.try_into().map_err(|_| invalid("invalid repl commit"))?;
            Ok(Request::ReplCommit {
                epoch,
                lsn,
                ack_durable,
                sha256,
            })
        }
        REQUEST_REPL_BOOTSTRAP_BEGIN => {
            let mut r = body;
            let shard_id =
                take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl bootstrap begin"))?;
            let epoch =
                take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl bootstrap begin"))?;
            let snapshot_lsn =
                take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl bootstrap begin"))?;
            Ok(Request::ReplBootstrapBegin {
                shard_id,
                epoch,
                snapshot_lsn,
                catalog_blob: r,
            })
        }
        REQUEST_REPL_BOOTSTRAP_FILE => {
            let mut r = body;
            let kind = take_byte(&mut r).ok_or_else(|| invalid("invalid repl bootstrap file"))?;
            let table_id =
                take_be_u128(&mut r).ok_or_else(|| invalid("invalid repl bootstrap file"))?;
            let part_name =
                take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl bootstrap file"))?;
            let rel_path =
                take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl bootstrap file"))?;
            let offset =
                take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl bootstrap file"))?;
            let total_len =
                take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl bootstrap file"))?;
            let finish_part =
                take_byte(&mut r).ok_or_else(|| invalid("invalid repl bootstrap file"))? != 0;
            Ok(Request::ReplBootstrapFile {
                kind,
                table_id,
                part_name,
                rel_path,
                offset,
                total_len,
                finish_part,
                data: r,
            })
        }
        REQUEST_REPL_BOOTSTRAP_END => {
            let mut r = body;
            let epoch = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl bootstrap end"))?;
            let snapshot_lsn =
                take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl bootstrap end"))?;
            let sha256: [u8; 32] = r
                .try_into()
                .map_err(|_| invalid("invalid repl bootstrap end"))?;
            Ok(Request::ReplBootstrapEnd {
                epoch,
                snapshot_lsn,
                sha256,
            })
        }
        REQUEST_TABLE_STATS => {
            let mut r = body;
            let db = take_str_ref(&mut r).ok_or_else(|| invalid("invalid table stats request"))?;
            let table =
                take_str_ref(&mut r).ok_or_else(|| invalid("invalid table stats request"))?;
            if !r.is_empty() {
                return Err(invalid("invalid table stats request"));
            }
            Ok(Request::TableStats { db, table })
        }
        REQUEST_SHUFFLE_PREPARE => {
            let mut r = body;
            let exchange_id =
                take_be_u128(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))?;
            let buffer_bytes =
                take_be_u64(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))?;
            let timeout_ms =
                take_be_u64(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))?;
            let count =
                take_be_u16(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))? as usize;
            let mut inputs = Vec::with_capacity(count.min(64));
            for _ in 0..count {
                let input_idx =
                    take_be_u16(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))?;
                let expected_senders =
                    take_be_u32(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))? as usize;
                let type_count =
                    take_be_u32(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))? as usize;
                let mut types = Vec::with_capacity(type_count.min(256));
                for _ in 0..type_count {
                    let ty_name =
                        take_str_ref(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))?;
                    let ty = DataType::from_name(ty_name)
                        .map_err(|_| invalid("invalid shuffle prepare column type"))?;
                    types.push(ty);
                }
                inputs.push(ShuffleInputSpec {
                    input_idx,
                    expected_senders,
                    types,
                });
            }
            if !r.is_empty() {
                return Err(invalid("invalid shuffle prepare"));
            }
            Ok(Request::ShufflePrepare(ShufflePrepareRequest {
                exchange_id,
                inputs,
                buffer_bytes,
                timeout_ms,
            }))
        }
        REQUEST_DAG_STAGE_SCATTER => {
            let mut r = body;
            let exchange_id =
                take_be_u128(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))?;
            let stage_id =
                take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))?;
            let catalog_version =
                take_be_u64(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))?;
            let plan_fingerprint =
                take_be_u64(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))?;
            let sender_id = take_str_ref(&mut r)
                .ok_or_else(|| invalid("invalid DAG stage scatter"))?
                .to_owned();
            let current_db = take_str_ref(&mut r)
                .ok_or_else(|| invalid("invalid DAG stage scatter"))?
                .to_owned();
            let sql = take_long_str(&mut r)
                .ok_or_else(|| invalid("invalid DAG stage scatter"))?
                .to_owned();
            let params = decode_query_params(&mut r)?;
            let cluster_stats = decode_cluster_stats(&mut r)?;
            let dag_config = decode_dag_config(&mut r)?;
            let compression =
                match take_byte(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))? {
                    0 => WireCompression::None,
                    1 => WireCompression::Lz4,
                    2 => WireCompression::Zstd,
                    _ => return Err(invalid("invalid shuffle compression")),
                };
            let consumed_count =
                take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))? as usize;
            let mut consumed_inputs = Vec::with_capacity(consumed_count.min(64));
            for _ in 0..consumed_count {
                consumed_inputs
                    .push(take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))?);
            }
            let out_count =
                take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))? as usize;
            let mut outputs = Vec::with_capacity(out_count.min(32));
            for _ in 0..out_count {
                let input_idx =
                    take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))?;
                let mode =
                    match take_byte(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))? {
                        0 => ShuffleMode::Broadcast,
                        1 => {
                            let k_count = take_be_u32(&mut r)
                                .ok_or_else(|| invalid("invalid DAG stage scatter"))?
                                as usize;
                            let mut key_columns = Vec::with_capacity(k_count.min(64));
                            for _ in 0..k_count {
                                key_columns.push(
                                    take_be_u32(&mut r)
                                        .ok_or_else(|| invalid("invalid DAG stage scatter"))?
                                        as usize,
                                );
                            }
                            let c_count = take_be_u32(&mut r)
                                .ok_or_else(|| invalid("invalid DAG stage scatter"))?
                                as usize;
                            let mut key_collations = Vec::with_capacity(c_count.min(64));
                            for _ in 0..c_count {
                                let cname = take_str_ref(&mut r)
                                    .ok_or_else(|| invalid("invalid DAG stage scatter"))?;
                                if cname.is_empty() {
                                    key_collations.push(coordinator_types::Collation::Binary);
                                } else {
                                    key_collations.push(coordinator_collation::intern(cname)?);
                                }
                            }
                            let null_policy = match take_byte(&mut r)
                                .ok_or_else(|| invalid("invalid DAG stage scatter"))?
                            {
                                0 => NullKeyPolicy::HashNull,
                                1 => NullKeyPolicy::DropNull,
                                2 => {
                                    let bucket = take_be_u32(&mut r)
                                        .ok_or_else(|| invalid("invalid DAG stage scatter"))?
                                        as usize;
                                    NullKeyPolicy::KeepLocal(bucket)
                                }
                                _ => return Err(invalid("invalid shuffle null policy")),
                            };
                            ShuffleMode::HashPartition {
                                key_columns,
                                key_collations,
                                null_policy,
                            }
                        }
                        _ => return Err(invalid("invalid shuffle mode")),
                    };
                let t_count = take_be_u32(&mut r)
                    .ok_or_else(|| invalid("invalid DAG stage scatter"))?
                    as usize;
                let mut target_shard_ids = Vec::with_capacity(t_count.min(256));
                for _ in 0..t_count {
                    target_shard_ids.push(
                        take_str_ref(&mut r)
                            .ok_or_else(|| invalid("invalid DAG stage scatter"))?
                            .to_owned(),
                    );
                }
                let emit_columns = match take_byte(&mut r)
                    .ok_or_else(|| invalid("invalid DAG stage scatter"))?
                {
                    0 => None,
                    1 => Some(
                        take_be_u32(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))?
                            as usize,
                    ),
                    _ => return Err(invalid("invalid shuffle emit_columns flag")),
                };
                outputs.push(DagStageOutputTarget {
                    input_idx,
                    mode,
                    target_shard_ids,
                    emit_columns,
                });
            }
            let (settings, mut tail) = decode_query_settings(r)?;
            let gtx_id = match take_u8(&mut tail) {
                Some(0) => None,
                Some(1) => Some(
                    take_be_u128(&mut tail).ok_or_else(|| invalid("invalid DAG stage scatter"))?,
                ),
                _ => return Err(invalid("invalid DAG stage scatter")),
            };
            let identity = decode_optional_execution_identity(&mut tail)?;
            if !tail.is_empty() {
                return Err(invalid("invalid DAG stage scatter"));
            }
            Ok(Request::DagStageScatter(DagStageScatterRequest {
                exchange_id,
                stage_id,
                catalog_version,
                plan_fingerprint,
                sender_id,
                current_db,
                sql,
                params,
                cluster_stats,
                dag_config,
                outputs,
                consumed_inputs,
                compression,
                settings,
                gtx_id,
                identity,
            }))
        }
        REQUEST_SHUFFLE_PUSH => {
            let mut r = body;
            let exchange_id =
                take_be_u128(&mut r).ok_or_else(|| invalid("invalid shuffle push"))?;
            let input_idx = take_be_u16(&mut r).ok_or_else(|| invalid("invalid shuffle push"))?;
            Ok(Request::ShufflePush {
                exchange_id,
                input_idx,
                wire_bytes: r,
            })
        }
        REQUEST_SHUFFLE_EOF => {
            let mut r = body;
            let exchange_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid shuffle eof"))?;
            let input_idx = take_be_u16(&mut r).ok_or_else(|| invalid("invalid shuffle eof"))?;
            let sender_id = take_str_ref(&mut r).ok_or_else(|| invalid("invalid shuffle eof"))?;
            if !r.is_empty() {
                return Err(invalid("invalid shuffle eof"));
            }
            Ok(Request::ShuffleEof {
                exchange_id,
                input_idx,
                sender_id,
            })
        }
        REQUEST_DAG_STAGE_STREAM => {
            let mut r = body;
            let exchange_id =
                take_be_u128(&mut r).ok_or_else(|| invalid("invalid DAG stage stream"))?;
            let stage_id =
                take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage stream"))?;
            let catalog_version =
                take_be_u64(&mut r).ok_or_else(|| invalid("invalid DAG stage stream"))?;
            let plan_fingerprint =
                take_be_u64(&mut r).ok_or_else(|| invalid("invalid DAG stage stream"))?;
            let current_db = take_str_ref(&mut r)
                .ok_or_else(|| invalid("invalid DAG stage stream"))?
                .to_owned();
            let sql = take_long_str(&mut r)
                .ok_or_else(|| invalid("invalid DAG stage stream"))?
                .to_owned();
            let params = decode_query_params(&mut r)?;
            let cluster_stats = decode_cluster_stats(&mut r)?;
            let dag_config = decode_dag_config(&mut r)?;
            let consumed_count =
                take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage stream"))? as usize;
            let mut consumed_inputs = Vec::with_capacity(consumed_count.min(64));
            for _ in 0..consumed_count {
                consumed_inputs
                    .push(take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage stream"))?);
            }
            let (settings, mut tail) = decode_query_settings(r)?;
            let gtx_id = match take_u8(&mut tail) {
                Some(0) => None,
                Some(1) => Some(
                    take_be_u128(&mut tail).ok_or_else(|| invalid("invalid DAG stage stream"))?,
                ),
                _ => return Err(invalid("invalid DAG stage stream")),
            };
            let identity = decode_optional_execution_identity(&mut tail)?;
            if !tail.is_empty() {
                return Err(invalid("invalid DAG stage stream"));
            }
            Ok(Request::DagStageStream(DagStageStreamRequest {
                exchange_id,
                stage_id,
                catalog_version,
                plan_fingerprint,
                current_db,
                sql,
                params,
                cluster_stats,
                dag_config,
                consumed_inputs,
                settings,
                gtx_id,
                identity,
            }))
        }
        REQUEST_SHUFFLE_ABORT => {
            let mut r = body;
            let exchange_id =
                take_be_u128(&mut r).ok_or_else(|| invalid("invalid shuffle abort"))?;
            let reason = take_str_ref(&mut r).ok_or_else(|| invalid("invalid shuffle abort"))?;
            if !r.is_empty() {
                return Err(invalid("invalid shuffle abort"));
            }
            Ok(Request::ShuffleAbort {
                exchange_id,
                reason,
            })
        }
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
        REQUEST_TX_BEGIN => {
            let mut r = body;
            let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx begin"))?;
            let read_only = match take_u8(&mut r) {
                Some(0) => false,
                Some(1) => true,
                _ => return Err(invalid("invalid tx begin")),
            };
            let current_db = take_str_ref(&mut r).ok_or_else(|| invalid("invalid tx begin"))?;
            let idle_timeout_ms = take_be_u64(&mut r).ok_or_else(|| invalid("invalid tx begin"))?;
            if !r.is_empty() {
                return Err(invalid("invalid tx begin"));
            }
            Ok(Request::TxBegin {
                gtx_id,
                read_only,
                current_db,
                idle_timeout_ms,
            })
        }
        REQUEST_TX_QUERY => {
            let mut r = body;
            let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx query"))?;
            let current_db = take_str_ref(&mut r).ok_or_else(|| invalid("invalid tx query"))?;
            let sql = take_long_str(&mut r).ok_or_else(|| invalid("invalid tx query"))?;
            let (settings, mut tail) = decode_query_settings(r)?;
            let identity = decode_optional_execution_identity(&mut tail)?;
            if !tail.is_empty() {
                return Err(invalid("invalid tx query"));
            }
            Ok(Request::TxQuery {
                gtx_id,
                current_db,
                sql,
                settings,
                identity,
            })
        }
        REQUEST_TX_QUERY_STREAM => {
            let mut r = body;
            let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx query stream"))?;
            let current_db =
                take_str_ref(&mut r).ok_or_else(|| invalid("invalid tx query stream"))?;
            let sql = take_long_str(&mut r).ok_or_else(|| invalid("invalid tx query stream"))?;
            let (settings, mut tail) = decode_query_settings(r)?;
            let identity = decode_optional_execution_identity(&mut tail)?;
            if !tail.is_empty() {
                return Err(invalid("invalid tx query stream"));
            }
            Ok(Request::TxQueryStream {
                gtx_id,
                current_db,
                sql,
                settings,
                identity,
            })
        }
        REQUEST_TX_INSERT => {
            let mut r = body;
            let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx insert"))?;
            let current_db = take_str_ref(&mut r).ok_or_else(|| invalid("invalid tx insert"))?;
            let prefix = take_long_str(&mut r).ok_or_else(|| invalid("invalid tx insert"))?;
            let format = take_str_ref(&mut r).ok_or_else(|| invalid("invalid tx insert"))?;
            let (settings, mut tail) = decode_query_settings(r)?;
            let identity = if tail.is_empty() {
                None
            } else {
                let id = decode_optional_execution_identity(&mut tail)?;
                if !tail.is_empty() {
                    return Err(invalid("invalid tx insert"));
                }
                id
            };
            Ok(Request::TxInsert {
                gtx_id,
                current_db,
                prefix,
                format,
                settings,
                identity,
            })
        }
        REQUEST_TX_SAVEPOINT => {
            let mut r = body;
            let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx savepoint"))?;
            let op_code = take_u8(&mut r).ok_or_else(|| invalid("invalid tx savepoint"))?;
            let op =
                TxSavepointOp::from_code(op_code).ok_or_else(|| invalid("invalid tx savepoint"))?;
            let name = take_str_ref(&mut r).ok_or_else(|| invalid("invalid tx savepoint"))?;
            if !r.is_empty() {
                return Err(invalid("invalid tx savepoint"));
            }
            Ok(Request::TxSavepoint { gtx_id, op, name })
        }
        REQUEST_TX_PREPARE => {
            let mut r = body;
            let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx prepare"))?;
            let timeout_ms = take_be_u64(&mut r).ok_or_else(|| invalid("invalid tx prepare"))?;
            if !r.is_empty() {
                return Err(invalid("invalid tx prepare"));
            }
            Ok(Request::TxPrepare { gtx_id, timeout_ms })
        }
        REQUEST_TX_COMMIT => {
            let mut r = body;
            let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx commit"))?;
            if !r.is_empty() {
                return Err(invalid("invalid tx commit"));
            }
            Ok(Request::TxCommit { gtx_id })
        }
        REQUEST_TX_ABORT => {
            let mut r = body;
            let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx abort"))?;
            if !r.is_empty() {
                return Err(invalid("invalid tx abort"));
            }
            Ok(Request::TxAbort { gtx_id })
        }
        REQUEST_BACKUP_SHARD => {
            let req: ShardBackupRequest = serde_json::from_slice(body)
                .map_err(|_| invalid("invalid backup shard request"))?;
            Ok(Request::BackupShard(Box::new(req)))
        }
        REQUEST_RESTORE_SHARD => {
            let req: ShardRestoreRequest = serde_json::from_slice(body)
                .map_err(|_| invalid("invalid restore shard request"))?;
            Ok(Request::RestoreShard(Box::new(req)))
        }
        REQUEST_KILL_BACKUP => {
            let mut r = body;
            let backup_id = take_str_ref(&mut r).ok_or_else(|| invalid("invalid kill backup"))?;
            if !r.is_empty() {
                return Err(invalid("invalid kill backup"));
            }
            Ok(Request::KillBackup { backup_id })
        }
        REQUEST_SEARCH_TERM_STATS => {
            let req: SearchTermStatsRequest = serde_json::from_slice(body)
                .map_err(|_| invalid("invalid search term stats request"))?;
            validate_search_term_stats_request(&req)?;
            Ok(Request::SearchTermStats(Box::new(req)))
        }
        REQUEST_SEARCH_SCATTER => {
            let mut r = body;
            let header_len = take_be_u32(&mut r)
                .ok_or_else(|| invalid("invalid search scatter request"))?
                as usize;
            let (header_bytes, rest) = r
                .split_at_checked(header_len)
                .ok_or_else(|| invalid("invalid search scatter request"))?;
            let header: WireSearchScatterHeader = serde_json::from_slice(header_bytes)
                .map_err(|_| invalid("invalid search scatter header"))?;
            if header.branches.len() > MAX_SEARCH_BRANCHES {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "search scatter branch count {} exceeds maximum {MAX_SEARCH_BRANCHES}",
                        header.branches.len()
                    ),
                ));
            }
            let compression = wire_compression_from_code(header.compression)
                .ok_or_else(|| invalid("invalid search scatter compression"))?;
            let bm25_global_stats = if let Some(ref entries) = header.bm25_global_stats {
                if entries.len() > MAX_SEARCH_BRANCHES {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!(
                            "bm25 global stats entry count {} exceeds maximum {MAX_SEARCH_BRANCHES}",
                            entries.len()
                        ),
                    ));
                }
                for entry in entries {
                    if entry.stats.term_doc_freqs.len() > MAX_TERM_STATS_TERMS {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            format!(
                                "bm25 global stats term count {} exceeds maximum {MAX_TERM_STATS_TERMS}",
                                entry.stats.term_doc_freqs.len()
                            ),
                        ));
                    }
                }
                Some(Arc::new(bm25_global_stats_from_entries(entries)))
            } else {
                None
            };
            let (settings, mut tail) = decode_query_settings(rest)?;
            let identity = decode_optional_execution_identity(&mut tail)?;
            if !tail.is_empty() {
                return Err(invalid("invalid search scatter trailing bytes"));
            }
            Ok(Request::SearchScatter(Box::new(SearchScatterRequest {
                database: header.database,
                table: header.table,
                user: header.user,
                catalog_version: header.catalog_version,
                branches: header.branches,
                settings,
                bm25_global_stats,
                pin_snapshot: header.pin_snapshot,
                snapshot_ttl_ms: header.snapshot_ttl_ms,
                compression,
                identity,
            })))
        }
        REQUEST_FETCH_BY_LOCATOR => {
            let mut r = body;
            let snapshot_token =
                take_be_u64(&mut r).ok_or_else(|| invalid("invalid fetch by locator request"))?;
            let release_flag =
                take_u8(&mut r).ok_or_else(|| invalid("invalid fetch by locator request"))?;
            if release_flag > 1 {
                return Err(invalid("invalid fetch by locator release flag"));
            }
            let comp_code =
                take_u8(&mut r).ok_or_else(|| invalid("invalid fetch by locator request"))?;
            let compression = wire_compression_from_code(comp_code)
                .ok_or_else(|| invalid("invalid fetch by locator compression"))?;
            let col_count = take_be_u16(&mut r)
                .ok_or_else(|| invalid("invalid fetch by locator request"))?
                as usize;
            if col_count > MAX_TWO_PHASE_FETCH_COLUMNS {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "locator fetch column count {col_count} exceeds maximum {MAX_TWO_PHASE_FETCH_COLUMNS}"
                    ),
                ));
            }
            let cols_bytes_len = col_count
                .checked_mul(4)
                .ok_or_else(|| invalid("invalid fetch by locator request"))?;
            let (cols_bytes, mut after_cols) = r
                .split_at_checked(cols_bytes_len)
                .ok_or_else(|| invalid("invalid fetch by locator request"))?;
            let locator_count = take_be_u32(&mut after_cols)
                .ok_or_else(|| invalid("invalid fetch by locator request"))?
                as usize;
            if locator_count > MAX_TWO_PHASE_FETCH_ROWS {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "locator fetch row count {locator_count} exceeds maximum {MAX_TWO_PHASE_FETCH_ROWS}"
                    ),
                ));
            }
            let expected_locator_bytes = locator_count
                .checked_mul(16)
                .ok_or_else(|| invalid("invalid fetch by locator request"))?;
            if after_cols.len() != expected_locator_bytes {
                return Err(invalid("invalid fetch by locator payload length"));
            }
            // All counts and exact byte lengths are verified before any heap allocation.
            let mut columns = Vec::with_capacity(col_count);
            for chunk in cols_bytes.as_chunks::<4>().0 {
                columns.push(u32::from_be_bytes(*chunk));
            }
            let mut locators = Vec::with_capacity(locator_count);
            for chunk in after_cols.as_chunks::<16>().0 {
                let container = u64::from_be_bytes(chunk[0..8].try_into().expect("8 bytes"));
                let row = u64::from_be_bytes(chunk[8..16].try_into().expect("8 bytes"));
                locators.push(RowLocator::new(container, row));
            }
            Ok(Request::FetchByLocator(Box::new(FetchByLocatorRequest {
                snapshot_token,
                release_snapshot: release_flag != 0,
                compression,
                columns,
                locators,
            })))
        }
        REQUEST_SEARCH_RELEASE_SNAPSHOT => {
            let mut r = body;
            let snapshot_token = take_be_u64(&mut r)
                .ok_or_else(|| invalid("invalid search release snapshot request"))?;
            if !r.is_empty() {
                return Err(invalid("invalid search release snapshot request"));
            }
            Ok(Request::SearchReleaseSnapshot { snapshot_token })
        }
        REQUEST_HELLO => {
            let (protocol, body) = body
                .split_first_chunk::<4>()
                .ok_or_else(|| invalid("invalid hello request"))?;
            let protocol = u32::from_be_bytes(*protocol);
            if protocol != PROTOCOL_VERSION {
                return Ok(Request::Hello {
                    protocol,
                    flags: 0,
                    client_version: "",
                    client_name: "",
                    os_user: "",
                    client_hostname: "",
                    client_agent: "",
                    client_revision: 0,
                    user: "",
                    password: "",
                    database: "",
                });
            }
            let (&flags, body) = body
                .split_first()
                .ok_or_else(|| invalid("invalid hello request"))?;
            let (length, body) = body
                .split_first_chunk::<2>()
                .ok_or_else(|| invalid("invalid hello request"))?;
            let (version, body) = body
                .split_at_checked(u16::from_be_bytes(*length) as usize)
                .ok_or_else(|| invalid("invalid hello request"))?;
            let client_version =
                std::str::from_utf8(version).map_err(|_| invalid("invalid hello request"))?;
            let (length, body) = body
                .split_first_chunk::<2>()
                .ok_or_else(|| invalid("invalid hello request"))?;
            let (name, body) = body
                .split_at_checked(u16::from_be_bytes(*length) as usize)
                .ok_or_else(|| invalid("invalid hello request"))?;
            let client_name =
                std::str::from_utf8(name).map_err(|_| invalid("invalid hello request"))?;
            let (os_user_len, body) = body
                .split_first_chunk::<2>()
                .ok_or_else(|| invalid("invalid hello request"))?;
            let (hostname_len, body) = body
                .split_first_chunk::<2>()
                .ok_or_else(|| invalid("invalid hello request"))?;
            let (agent_len, body) = body
                .split_first_chunk::<2>()
                .ok_or_else(|| invalid("invalid hello request"))?;
            let (revision, body) = body
                .split_first_chunk::<8>()
                .ok_or_else(|| invalid("invalid hello request"))?;
            let (os_user, body) = body
                .split_at_checked(u16::from_be_bytes(*os_user_len) as usize)
                .ok_or_else(|| invalid("invalid hello request"))?;
            let (hostname, body) = body
                .split_at_checked(u16::from_be_bytes(*hostname_len) as usize)
                .ok_or_else(|| invalid("invalid hello request"))?;
            let (agent, body) = body
                .split_at_checked(u16::from_be_bytes(*agent_len) as usize)
                .ok_or_else(|| invalid("invalid hello request"))?;
            let (user_len, body) = body
                .split_first_chunk::<2>()
                .ok_or_else(|| invalid("invalid hello request"))?;
            let (user, body) = body
                .split_at_checked(u16::from_be_bytes(*user_len) as usize)
                .ok_or_else(|| invalid("invalid hello request"))?;
            let (password_len, body) = body
                .split_first_chunk::<2>()
                .ok_or_else(|| invalid("invalid hello request"))?;
            let (password, database) = body
                .split_at_checked(u16::from_be_bytes(*password_len) as usize)
                .ok_or_else(|| invalid("invalid hello request"))?;
            Ok(Request::Hello {
                protocol,
                flags,
                client_version,
                client_name,
                os_user: std::str::from_utf8(os_user)
                    .map_err(|_| invalid("invalid hello request"))?,
                client_hostname: std::str::from_utf8(hostname)
                    .map_err(|_| invalid("invalid hello request"))?,
                client_agent: std::str::from_utf8(agent)
                    .map_err(|_| invalid("invalid hello request"))?,
                client_revision: u64::from_be_bytes(*revision),
                user: std::str::from_utf8(user).map_err(|_| invalid("invalid hello request"))?,
                password: std::str::from_utf8(password)
                    .map_err(|_| invalid("invalid hello request"))?,
                database: std::str::from_utf8(database)
                    .map_err(|_| invalid("invalid hello request"))?,
            })
        }
        _ => Err(invalid("unknown request kind")),
    }
}

fn decode_query_settings(mut body: &[u8]) -> Result<(Vec<coordinator_sql::Setting>, &[u8]), Error> {
    let invalid = || Error::new(ErrorCode::ProtocolError, "invalid query settings request");
    let (count, rest) = body.split_first_chunk::<2>().ok_or_else(invalid)?;
    body = rest;
    let count = u16::from_be_bytes(*count) as usize;
    let mut settings = Vec::with_capacity(count.min(64));
    for _ in 0..count {
        let (length, rest) = body.split_first_chunk::<2>().ok_or_else(invalid)?;
        let raw_length = u16::from_be_bytes(*length);
        let tag = raw_length & 0xC000;
        let name_len = (raw_length & 0x3FFF) as usize;
        let (name, rest) = rest.split_at_checked(name_len).ok_or_else(invalid)?;
        let name = std::str::from_utf8(name).map_err(|_| invalid())?;
        match tag {
            0x8000 => {
                let (length, rest) = rest.split_first_chunk::<4>().ok_or_else(invalid)?;
                let (text, rest) = rest
                    .split_at_checked(u32::from_be_bytes(*length) as usize)
                    .ok_or_else(invalid)?;
                let text = std::str::from_utf8(text).map_err(|_| invalid())?;
                settings.push(coordinator_sql::Setting {
                    name: name.to_owned(),
                    value: coordinator_sql::Literal::Text(text.to_owned()),
                });
                body = rest;
            }
            0x4000 => {
                let (bytes, rest) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
                let value = f64::from_be_bytes(*bytes);
                if !value.is_finite() {
                    return Err(invalid());
                }
                settings.push(coordinator_sql::Setting {
                    name: name.to_owned(),
                    value: coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
                        text: value.to_string(),
                        value: coordinator_sql::NumberValue::Float64(value),
                    }),
                });
                body = rest;
            }
            0x0000 => {
                let (value, rest) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
                let value = u64::from_be_bytes(*value);
                settings.push(coordinator_sql::Setting {
                    name: name.to_owned(),
                    value: coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
                        text: value.to_string(),
                        value: coordinator_sql::NumberValue::UInt64(value),
                    }),
                });
                body = rest;
            }
            _ => return Err(invalid()),
        }
    }
    Ok((settings, body))
}

/** Current binary schema version of [`NodeStatusPayload`]. */
pub const NODE_STATUS_VERSION: u8 = 1;
/** Flag bit in [`NodeStatusPayload`]: this server is currently read-only. */
pub const NODE_STATUS_FLAG_READONLY: u8 = 0x01;

/** Extensible status payload returned in response to [`REQUEST_NODE_STATUS`]. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeStatusPayload {
    pub free_bytes: u64,
    pub total_bytes: u64,
    pub readonly: bool,
    pub node_id: String,
    pub server_version: String,
    /** Forward-compatible extension key/value pairs (e.g. zone, cpu_load). */
    pub extra: Vec<(String, String)>,
}

/** Build the extensible success response to [`REQUEST_NODE_STATUS`]. */
pub fn node_status_response(status: &NodeStatusPayload) -> Vec<u8> {
    let mut payload = Vec::with_capacity(
        32 + status.node_id.len() + status.server_version.len() + status.extra.len() * 16,
    );
    payload.push(STATUS_OK);
    payload.push(NODE_STATUS_VERSION);
    payload.extend_from_slice(&status.free_bytes.to_be_bytes());
    payload.extend_from_slice(&status.total_bytes.to_be_bytes());
    let flags = if status.readonly {
        NODE_STATUS_FLAG_READONLY
    } else {
        0
    };
    payload.push(flags);
    push_short_str(&mut payload, &status.node_id);
    push_short_str(&mut payload, &status.server_version);
    let extra_count = u16::try_from(status.extra.len()).unwrap_or(u16::MAX);
    payload.extend_from_slice(&extra_count.to_be_bytes());
    for (k, v) in status.extra.iter().take(usize::from(extra_count)) {
        push_short_str(&mut payload, k);
        push_short_str(&mut payload, v);
    }
    payload
}

/** Decode the body after [`STATUS_OK`] of a [`REQUEST_NODE_STATUS`] response. */
pub fn decode_node_status(body: &[u8]) -> Option<NodeStatusPayload> {
    if body.len() < 18 {
        return None;
    }
    let version = body[0];
    if version != NODE_STATUS_VERSION {
        return None;
    }
    let free_bytes = u64::from_be_bytes(body[1..9].try_into().ok()?);
    let total_bytes = u64::from_be_bytes(body[9..17].try_into().ok()?);
    let flags = body[17];
    let mut rest = &body[18..];
    let node_id = read_short_str(&mut rest)?;
    let server_version = read_short_str(&mut rest)?;
    if rest.len() < 2 {
        return None;
    }
    let extra_count = u16::from_be_bytes([rest[0], rest[1]]) as usize;
    rest = &rest[2..];
    let mut extra = Vec::with_capacity(extra_count.min(64));
    for _ in 0..extra_count {
        let k = read_short_str(&mut rest)?;
        let v = read_short_str(&mut rest)?;
        extra.push((k, v));
    }
    Some(NodeStatusPayload {
        free_bytes,
        total_bytes,
        readonly: (flags & NODE_STATUS_FLAG_READONLY) != 0,
        node_id,
        server_version,
        extra,
    })
}

fn push_short_str(buf: &mut Vec<u8>, s: &str) {
    let len = s.floor_char_boundary(usize::from(u16::MAX));
    buf.extend_from_slice(&(len as u16).to_be_bytes());
    buf.extend_from_slice(&s.as_bytes()[..len]);
}

fn read_short_str(rest: &mut &[u8]) -> Option<String> {
    if rest.len() < 2 {
        return None;
    }
    let len = u16::from_be_bytes([rest[0], rest[1]]) as usize;
    *rest = &rest[2..];
    if rest.len() < len {
        return None;
    }
    let text = std::str::from_utf8(&rest[..len]).ok()?.to_owned();
    *rest = &rest[len..];
    Some(text)
}

/**
 * Build the success response to a [`REQUEST_HELLO`]: [`STATUS_OK`],
 * [`PROTOCOL_VERSION`], `max_message_size`, the length-prefixed `server_version`,
 * and `database`.
 *
 * # Panics
 *
 * When `server_version` is longer than 65535 bytes; it is the server's own release
 * string, a few bytes long.
 *
 * # Examples
 *
 * ```text
 * hello_response("0.1.0", "default", 16 * 1024 * 1024)
 *     -> 00  00 00 00 06  01 00 00 00  00 05 "0.1.0"  "default"
 * ```
 */
pub fn hello_response(server_version: &str, database: &str, max_message_size: u32) -> Vec<u8> {
    let length = u16::try_from(server_version.len()).expect("a release string is short");
    let mut payload = Vec::with_capacity(11 + server_version.len() + database.len());
    payload.push(STATUS_OK);
    payload.extend_from_slice(&PROTOCOL_VERSION.to_be_bytes());
    payload.extend_from_slice(&max_message_size.to_be_bytes());
    payload.extend_from_slice(&length.to_be_bytes());
    payload.extend_from_slice(server_version.as_bytes());
    payload.extend_from_slice(database.as_bytes());
    payload
}

/**
 * Decode the body of a successful hello response (everything after the
 * [`STATUS_OK`] byte).
 *
 * # Returns
 *
 * The server's protocol version, release, and database name, or `None` when the
 * body is truncated or not UTF-8.
 *
 * # Examples
 *
 * ```text
 * decode_hello(b"\x00\x00\x00\x06\x01\x00\x00\x00\x00\x050.1.0default")
 *     -> Some(ServerHello {
 *         protocol: 6, max_message_size: 16 * 1024 * 1024,
 *         version: "0.1.0", database: "default"
 *     })
 * ```
 */
pub fn decode_hello(body: &[u8]) -> Option<ServerHello<'_>> {
    let (protocol, body) = body.split_first_chunk::<4>()?;
    let (max_message_size, body) = body.split_first_chunk::<4>()?;
    let max_message_size = u32::from_be_bytes(*max_message_size);
    if (max_message_size as usize) < MIN_FRAME {
        return None;
    }
    let (length, body) = body.split_first_chunk::<2>()?;
    let (version, database) = body.split_at_checked(usize::from(u16::from_be_bytes(*length)))?;
    Some(ServerHello {
        protocol: u32::from_be_bytes(*protocol),
        max_message_size,
        version: std::str::from_utf8(version).ok()?,
        database: std::str::from_utf8(database).ok()?,
    })
}

/**
 * Build the success response to a [`REQUEST_COMPLETE`]: [`STATUS_OK`], the 4-byte
 * big-endian `start` offset, and the `candidates` separated by `\n`.
 *
 * A candidate never contains `\n` (the completer skips names with control
 * characters). Candidates that would push the payload past [`MAX_FRAME`] are left
 * out, so the payload always fits in one frame.
 *
 * # Examples
 *
 * ```text
 * completion_response(14, &["users", "usage"]) -> 00  00 00 00 0E  "users\nusage"
 * completion_response(3, &[])                  -> 00  00 00 00 03
 * ```
 */
#[cfg(test)]
pub fn completion_response(start: usize, candidates: &[String]) -> Vec<u8> {
    completion_response_with_limit(start, candidates, MAX_FRAME)
}

/** [`completion_response`] with `max_message` as the payload ceiling. */
pub fn completion_response_with_limit(
    start: usize,
    candidates: &[String],
    max_message: usize,
) -> Vec<u8> {
    let start = u32::try_from(start).expect("a completion offset lies inside a frame");
    let length = 5 + candidates
        .iter()
        .map(|candidate| candidate.len() + 1)
        .sum::<usize>();
    let mut payload = Vec::with_capacity(length.min(max_message));
    payload.push(STATUS_OK);
    payload.extend_from_slice(&start.to_be_bytes());
    for (index, candidate) in candidates.iter().enumerate() {
        debug_assert!(
            !candidate.contains('\n'),
            "a completion candidate contains a newline"
        );
        let separator = usize::from(index != 0);
        if payload.len() + separator + candidate.len() > max_message {
            break;
        }
        if separator == 1 {
            payload.push(b'\n');
        }
        payload.extend_from_slice(candidate.as_bytes());
    }
    payload
}

/**
 * Decode the body of a successful completion response (everything after the
 * [`STATUS_OK`] byte).
 *
 * # Returns
 *
 * The offset where the replaced word starts and the candidates, or `None` when the
 * body is shorter than the offset or not UTF-8.
 *
 * # Examples
 *
 * ```text
 * decode_completion(b"\x00\x00\x00\x0Eusers\nusage") -> Some((14, ["users", "usage"]))
 * decode_completion(b"\x00\x00\x00\x03")             -> Some((3, []))
 * ```
 */
pub fn decode_completion(body: &[u8]) -> Option<(usize, Vec<&str>)> {
    let (start, candidates) = body.split_first_chunk::<4>()?;
    let candidates = std::str::from_utf8(candidates).ok()?;
    let candidates = if candidates.is_empty() {
        Vec::new()
    } else {
        candidates.split('\n').collect()
    };
    Some((u32::from_be_bytes(*start) as usize, candidates))
}

/**
 * Build the success response to [`REQUEST_HISTORY_LOAD`]: [`STATUS_OK`], the 4-byte
 * big-endian entry count, then length-prefixed UTF-8 entries oldest first.
 *
 * If all `entries` do not fit in `max_message`, the oldest entries are dropped so the
 * newest suffix fits in one frame.
 */
pub fn history_response_with_limit(entries: &[String], max_message: usize) -> Vec<u8> {
    let mut used = 5usize; // STATUS_OK + count
    let mut start = entries.len();
    for (idx, entry) in entries.iter().enumerate().rev() {
        let needed = 4usize.saturating_add(entry.len());
        if used.saturating_add(needed) > max_message {
            break;
        }
        used += needed;
        start = idx;
    }
    let kept = &entries[start..];
    let mut payload = Vec::with_capacity(used);
    payload.push(STATUS_OK);
    payload.extend_from_slice(&(kept.len() as u32).to_be_bytes());
    for entry in kept {
        payload.extend_from_slice(&(entry.len() as u32).to_be_bytes());
        payload.extend_from_slice(entry.as_bytes());
    }
    payload
}

/** Build the success response to [`REQUEST_HISTORY_APPEND`]: a single [`STATUS_OK`] byte. */
pub fn history_append_response() -> Vec<u8> {
    vec![STATUS_OK]
}

/**
 * Decode a length-prefixed list of UTF-8 history entries (used for both
 * [`REQUEST_HISTORY_APPEND`] bodies and [`REQUEST_HISTORY_LOAD`] response bodies).
 */
pub fn decode_history(body: &[u8]) -> Option<Vec<&str>> {
    let (count, mut rest) = body.split_first_chunk::<4>()?;
    let count = u32::from_be_bytes(*count) as usize;
    // Each entry occupies at least 4 bytes for its length prefix.
    if count > rest.len() / 4 {
        return None;
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let (len, tail) = rest.split_first_chunk::<4>()?;
        let len = u32::from_be_bytes(*len) as usize;
        let (raw, tail) = tail.split_at_checked(len)?;
        entries.push(std::str::from_utf8(raw).ok()?);
        rest = tail;
    }
    rest.is_empty().then_some(entries)
}

/**
 * Build an error response: [`STATUS_ERROR`], the error's permanent code as a 2-byte
 * big-endian number, and its full text (`Display`) in UTF-8.
 *
 * The text is the line every channel shows, so the client prints it as it is and
 * the server logs the same line; the number lets a program branch on the code
 * without reading the text.
 *
 * # Returns
 *
 * The payload. An error whose text would push the payload past [`MAX_FRAME`] is
 * replaced by an [`ErrorCode::ResponseTooLarge`] error that names the original
 * code, so the payload always fits in a frame. [`decode_error`] reads it back.
 *
 * # Examples
 *
 * ```text
 * error_response(&Error::new(ErrorCode::UnknownTable, "Unknown table t"))
 *     -> 01  03 EA  "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table t"
 * ```
 */
#[cfg(test)]
pub fn error_response(error: &Error) -> Vec<u8> {
    error_response_with_limit(error, MAX_FRAME)
}

/** [`error_response`] with `max_message` as the payload ceiling. */
pub fn error_response_with_limit(error: &Error, max_message: usize) -> Vec<u8> {
    let text = error.to_string();
    if ERROR_HEADER + text.len() > max_message {
        // The replacement is a short fixed message, so it fits the minimum frame.
        let message = format!(
            "the text of error {} ({}) exceeds the {} response limit",
            error.code(),
            error.name(),
            message_size(max_message)
        );
        let replacement = Error::new(ErrorCode::ResponseTooLarge, message);
        return encode_error(replacement.code(), &replacement.to_string());
    }
    encode_error(error.code(), &text)
}

/** The error response payload for the code number `code` and the full text `text`. */
fn encode_error(code: u16, text: &str) -> Vec<u8> {
    let mut payload = Vec::with_capacity(ERROR_HEADER + text.len());
    payload.push(STATUS_ERROR);
    payload.extend_from_slice(&code.to_be_bytes());
    payload.extend_from_slice(text.as_bytes());
    payload
}

/**
 * Decode the body of an error response (everything after the [`STATUS_ERROR`]
 * byte).
 *
 * # Returns
 *
 * The code number and the full text, or `None` when the body is shorter than the
 * code or the text is not UTF-8. The number is returned as sent, not as an
 * [`ErrorCode`]: a server of a later release may send a code this build does not
 * know, and its text still prints as it is.
 *
 * # Examples
 *
 * ```text
 * decode_error(b"\x03\xEACoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: ...")
 *     -> Some((1002, "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: ..."))
 * decode_error(b"\x03")                    -> None
 * ```
 */
pub fn decode_error(body: &[u8]) -> Option<(u16, &str)> {
    let (code, text) = body.split_first_chunk::<2>()?;
    Some((u16::from_be_bytes(*code), std::str::from_utf8(text).ok()?))
}

/**
 * Build the success response to a [`REQUEST_QUERY`]: [`STATUS_OK`] and the result
 * set of `result`.
 *
 * The body is the column count as a varint; for each column its name and its type's
 * canonical name (`Nullable(Int64)`, `DateTime('UTC')`), each as a varint byte length
 * and UTF-8; then each row as a varint byte length and its RowBinary values laid out
 * by the column types. A statement without a result set has zero columns and no rows.
 * Lengths use unsigned LEB128, and numbers use their type's fixed width, so
 * every value keeps its type: the client aligns numbers, prints a `Date` as a date,
 * and tells NULL from the text `'NULL'`.
 *
 * # Returns
 *
 * The payload.
 *
 * # Errors
 *
 * * [`ErrorCode::ResponseTooLarge`] (`result exceeds the 16 MiB response limit`) when
 *   the payload would exceed [`MAX_FRAME`]. The check runs after each row, so a huge
 *   result is abandoned early instead of being encoded in full.
 * * [`ErrorCode::InternalError`] when `result` has another number of types than
 *   columns, or a row holds a value that is not one of its column's type: the result's
 *   producer broke the [`QueryResult`] contract.
 *
 * # Examples
 *
 * ```text
 * result_response(SELECT 1 AS one)              -> Ok(00  01  03 "one" 05 "UInt8"  01 01)
 * result_response(CREATE TABLE t(x UInt8))     -> Ok(00  00)
 * ```
 */
#[cfg(test)]
pub fn result_response(result: &QueryResult) -> Result<Vec<u8>, Error> {
    result_response_with_limit(result, MAX_FRAME)
}

/** [`result_response`] with `max_message` as the payload ceiling. */
pub fn result_response_with_limit(
    result: &QueryResult,
    max_message: usize,
) -> Result<Vec<u8>, Error> {
    if result.types.len() != result.columns.len() {
        return Err(Error::internal(format!(
            "a result of {} columns has {} types",
            result.columns.len(),
            result.types.len()
        )));
    }
    let names: Vec<String> = result.types.iter().map(DataType::to_string).collect();
    let header: usize = result
        .columns
        .iter()
        .zip(&names)
        .map(|(name, ty)| name.len() + ty.len() + 2)
        .sum();
    let mut payload = Vec::with_capacity((2 + header).min(max_message));
    payload.push(STATUS_OK);
    write_varint(result.columns.len() as u64, &mut payload);
    for (name, ty) in result.columns.iter().zip(&names) {
        write_varint(name.len() as u64, &mut payload);
        payload.extend_from_slice(name.as_bytes());
        write_varint(ty.len() as u64, &mut payload);
        payload.extend_from_slice(ty.as_bytes());
    }
    let layout = RowBinaryLayout::new(&result.types);
    // The length prefix comes before the row, but the codec learns the length only
    // while encoding: each row goes through one reused buffer.
    let mut encoded = Vec::new();
    for row in &result.rows {
        encoded.clear();
        layout.encode(row, &mut encoded)?;
        write_varint(encoded.len() as u64, &mut payload);
        payload.extend_from_slice(&encoded);
        if payload.len() > max_message {
            return Err(Error::new(
                ErrorCode::ResponseTooLarge,
                result_too_large(max_message),
            ));
        }
    }
    if payload.len() > max_message {
        return Err(Error::new(
            ErrorCode::ResponseTooLarge,
            result_too_large(max_message),
        ));
    }
    Ok(payload)
}

/**
 * A decoded result set: the body of a successful query response (see
 * [`result_response`]). The column names and the rows borrow from the payload.
 */
#[derive(Debug)]
pub struct ResultSet<'a> {
    /** The column names in `SELECT` order; empty for a statement without a result set. */
    pub columns: Vec<&'a str>,
    /** The type of each column, parallel to `columns`. */
    pub types: Vec<DataType>,
    /** The number of rows. */
    pub row_count: usize,
    /** The layout of the rows, by `types`. */
    layout: RowBinaryLayout,
    /** The encoded rows, each already checked by [`decode_result`]. */
    rows: &'a [u8],
}

impl<'a> ResultSet<'a> {
    /**
     * A cursor at the first row. Every call starts over, so a renderer can pass over
     * the rows more than once without keeping them decoded.
     *
     * # Examples
     *
     * ```text
     * let mut rows = result.rows();
     * let mut row = Vec::new();
     * while rows.next_into(&mut row) {
     *     // row.len() == result.columns.len(), row[i] a value of result.types[i]
     * }
     * ```
     */
    pub fn rows(&self) -> Rows<'_> {
        Rows {
            rest: self.rows,
            layout: &self.layout,
        }
    }
}

/** A cursor over the rows of a [`ResultSet`]. */
pub struct Rows<'a> {
    /** The rows not read yet. */
    rest: &'a [u8],
    /** The layout of the rows. */
    layout: &'a RowBinaryLayout,
}

impl Rows<'_> {
    /**
     * Decode the next row into `row`, replacing what it held.
     *
     * # Returns
     *
     * `true` with the row in `row`, which has one value per column; `false` after
     * the last row.
     */
    pub fn next_into(&mut self, row: &mut Vec<Value>) -> bool {
        let Some((encoded, rest)) = split_record(self.rest) else {
            return false;
        };
        *row = decode_row(self.layout, encoded).expect("decode_result checked every row");
        self.rest = rest;
        true
    }
}

/**
 * Decode the body of a successful query response (everything after the
 * [`STATUS_OK`] byte).
 *
 * Every row is checked here, once: its length prefix fits in the body, and it decodes
 * by the column types to one value per column. Reading the rows afterwards cannot
 * fail, so a renderer never stops halfway through its output.
 *
 * # Returns
 *
 * The result set, or `None` when the body is truncated, a name is not UTF-8, a type
 * name names no type this build knows, or a row is malformed or has another number
 * of values than there are columns.
 *
 * # Examples
 *
 * ```text
 * decode_result(b"\x01\x03one\x05UInt8\x02\x04\x01") -> Some(ResultSet { columns: ["one"], row_count: 1, .. })
 * decode_result(b"\x00")                              -> Some(ResultSet { columns: [], row_count: 0, .. })
 * decode_result(b"\x01\x03on")                        -> None
 * ```
 */
pub fn decode_result(body: &[u8]) -> Option<ResultSet<'_>> {
    let (count, mut rest) = split_varint(body)?;
    // Every column takes at least its two length bytes, so a corrupt count cannot
    // reserve more than the body holds.
    let mut columns = Vec::with_capacity(count.min(rest.len()));
    let mut types = Vec::with_capacity(count.min(rest.len()));
    for _ in 0..count {
        let (name, tail) = split_text(rest)?;
        let (ty, tail) = split_text(tail)?;
        columns.push(name);
        types.push(DataType::from_name(ty).ok()?);
        rest = tail;
    }
    let layout = RowBinaryLayout::new(&types);
    let rows = rest;
    let mut row_count = 0;
    while !rest.is_empty() {
        let (encoded, tail) = split_record(rest)?;
        decode_row(&layout, encoded)?;
        row_count += 1;
        rest = tail;
    }
    Some(ResultSet {
        columns,
        types,
        row_count,
        layout,
        rows,
    })
}

/** Target per-frame payload size when chunking streaming result batches (4 MiB). */
const STREAM_BATCH_TARGET_BYTES: usize = 4 * 1024 * 1024;

/** Build the opening [`STATUS_STREAM_HEADER`] frame advertising column names and types. */
pub fn stream_header_response(
    columns: &[String],
    types: &[DataType],
    max_message: usize,
) -> Result<Vec<u8>, Error> {
    if types.len() != columns.len() {
        return Err(Error::internal(format!(
            "a stream header of {} columns has {} types",
            columns.len(),
            types.len()
        )));
    }
    let names: Vec<String> = types.iter().map(DataType::to_string).collect();
    let mut payload = Vec::with_capacity(64);
    payload.push(STATUS_STREAM_HEADER);
    write_varint(columns.len() as u64, &mut payload);
    for (name, ty) in columns.iter().zip(&names) {
        write_varint(name.len() as u64, &mut payload);
        payload.extend_from_slice(name.as_bytes());
        write_varint(ty.len() as u64, &mut payload);
        payload.extend_from_slice(ty.as_bytes());
    }
    if payload.len() > max_message {
        return Err(Error::new(
            ErrorCode::ResponseTooLarge,
            result_too_large(max_message),
        ));
    }
    Ok(payload)
}

/**
 * Encode a columnar [`Block`] into one or more compressed [`STATUS_STREAM_BLOCK`] frames,
 * each strictly bounded by `max_message`, and pass each frame to `emit`.
 */
pub fn emit_stream_block_frames<F>(
    block: &Block,
    compression: WireCompression,
    max_message: usize,
    mut emit: F,
) -> Result<(), Error>
where
    F: FnMut(&[u8]) -> Result<(), Error>,
{
    if block.rows() == 0 {
        return Ok(());
    }
    let body_limit = max_message.saturating_sub(1).max(64);
    let mut frame = Vec::new();
    encode_block_wire_chunked(block, compression, body_limit, |wire| {
        frame.clear();
        frame.reserve(1 + wire.len());
        frame.push(STATUS_STREAM_BLOCK);
        frame.extend_from_slice(wire);
        emit(&frame)
    })
}

/** Decode the body of a [`STATUS_STREAM_BLOCK`] frame directly into a typed [`Block`]. */
pub fn decode_stream_block(
    schema: &Arc<BlockSchema>,
    body: &[u8],
    memory: &MemoryTracker,
) -> Result<Block, Error> {
    decode_block_wire(schema, body, memory)
}

/**
 * Encode `rows` into one or more [`STATUS_STREAM_BATCH`] frames, each strictly bounded by
 * `max_message`, and pass each frame to `emit`.
 */
#[allow(dead_code)]
pub fn emit_stream_batch_frames<F>(
    types: &[DataType],
    rows: &[Vec<Value>],
    max_message: usize,
    mut emit: F,
) -> Result<(), Error>
where
    F: FnMut(&[u8]) -> Result<(), Error>,
{
    if rows.is_empty() {
        return Ok(());
    }
    let chunk_limit = max_message.clamp(1024, STREAM_BATCH_TARGET_BYTES);
    let layout = RowBinaryLayout::new(types);
    let mut payload = Vec::with_capacity(chunk_limit.min(64 * 1024));
    payload.push(STATUS_STREAM_BATCH);
    let mut encoded = Vec::new();
    let mut len_prefix = Vec::new();

    for row in rows {
        encoded.clear();
        layout.encode(row, &mut encoded)?;
        len_prefix.clear();
        write_varint(encoded.len() as u64, &mut len_prefix);
        let row_bytes = len_prefix.len() + encoded.len();
        if 1 + row_bytes > max_message {
            return Err(Error::new(
                ErrorCode::ResponseTooLarge,
                result_too_large(max_message),
            ));
        }
        if payload.len() > 1 && payload.len() + row_bytes > chunk_limit {
            emit(&payload)?;
            payload.clear();
            payload.push(STATUS_STREAM_BATCH);
        }
        payload.extend_from_slice(&len_prefix);
        payload.extend_from_slice(&encoded);
    }

    if payload.len() > 1 {
        emit(&payload)?;
    }
    Ok(())
}

/** Build the closing [`STATUS_STREAM_END`] frame marking clean EOF of a streaming query. */
pub fn stream_end_response() -> Vec<u8> {
    vec![STATUS_STREAM_END]
}

/** Decode the body of a [`STATUS_STREAM_HEADER`] frame (everything after the status byte). */
pub fn decode_stream_header(body: &[u8]) -> Option<(Vec<String>, Vec<DataType>)> {
    let (count, mut rest) = split_varint(body)?;
    let mut columns = Vec::with_capacity(count.min(rest.len()));
    let mut types = Vec::with_capacity(count.min(rest.len()));
    for _ in 0..count {
        let (name, tail) = split_text(rest)?;
        let (ty, tail) = split_text(tail)?;
        columns.push(name.to_owned());
        types.push(DataType::from_name(ty).ok()?);
        rest = tail;
    }
    if !rest.is_empty() {
        return None;
    }
    Some((columns, types))
}

/** Decode the body of a [`STATUS_STREAM_BATCH`] frame using the stream's column `types`. */
pub fn decode_stream_batch(body: &[u8], types: &[DataType]) -> Option<Vec<Vec<Value>>> {
    let layout = RowBinaryLayout::new(types);
    let mut rest = body;
    let mut rows = Vec::new();
    while !rest.is_empty() {
        let (encoded, tail) = split_record(rest)?;
        rows.push(decode_row(&layout, encoded)?);
        rest = tail;
    }
    Some(rows)
}

/**
 * The values of the encoded row `encoded`, one per column of `layout`, or `None` when
 * it does not decode or stores another number of columns.
 */
fn decode_row(layout: &RowBinaryLayout, encoded: &[u8]) -> Option<Vec<Value>> {
    let mut rest = encoded;
    let mut row = Vec::with_capacity(layout.types.len());
    for ty in &layout.types {
        row.push(value_codec::read_value(ty, &mut rest).ok()?);
    }
    rest.is_empty().then_some(row)
}

/** Split a leading varint off `bytes`: its value as `usize` and the rest. */
fn split_varint(mut bytes: &[u8]) -> Option<(usize, &[u8])> {
    let value = leb128::read_var_uint(&mut bytes).ok()?;
    Some((usize::try_from(value).ok()?, bytes))
}

/** Split a varint-length-prefixed UTF-8 text off `bytes`: the text and the rest. */
fn split_text(bytes: &[u8]) -> Option<(&str, &[u8])> {
    let (text, rest) = split_record(bytes)?;
    Some((std::str::from_utf8(text).ok()?, rest))
}

/**
 * Split the length-prefixed bytes at the start of `bytes` (a row, a name) from the
 * rest.
 *
 * # Returns
 *
 * The prefixed bytes and the rest, or `None` when `bytes` is empty or holds less than
 * the prefix announces.
 */
fn split_record(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length, rest) = split_varint(bytes)?;
    rest.split_at_checked(length)
}

#[cfg(test)]
mod tests {
    use super::*;

    /** The payload of the one frame `write` produces. */
    fn sent(write: impl FnOnce(&mut Vec<u8>) -> io::Result<()>) -> Vec<u8> {
        let mut wire = Vec::new();
        write(&mut wire).unwrap();
        read_frame(&mut wire.as_slice()).unwrap().unwrap()
    }

    #[test]
    fn query_request_round_trips() {
        let payload = sent(|wire| write_query(wire, "SELECT 1;"));
        assert_eq!(payload, b"\x00SELECT 1;");
        assert_eq!(
            decode_request(&payload).unwrap(),
            Request::Query("SELECT 1;")
        );
    }

    #[test]
    fn import_request_round_trips() {
        let payload = sent(|wire| write_import_with_limit(wire, "upload-token", MAX_FRAME));
        assert_eq!(payload, b"\x07upload-token");
        assert_eq!(
            decode_request(&payload).unwrap(),
            Request::Import("upload-token")
        );
    }

    #[test]
    fn query_settings_and_insert_frames_round_trip() {
        let settings = vec![coordinator::parse_query_setting("max_workers", "2").unwrap()];
        let payload =
            sent(|wire| write_query_settings_with_limit(wire, "SELECT 1", &settings, MAX_FRAME));
        assert_eq!(
            decode_request(&payload).unwrap(),
            Request::QueryWithSettings {
                sql: "SELECT 1",
                settings: settings.clone(),
            }
        );

        let payload = sent(|wire| {
            write_insert_with_limit(wire, "INSERT INTO t", "csv", &settings, MAX_FRAME)
        });
        assert_eq!(
            decode_request(&payload).unwrap(),
            Request::Insert {
                prefix: "INSERT INTO t",
                format: "csv",
                settings,
            }
        );
        let payload = sent(|wire| write_insert_data(wire, b"1,a\n", MAX_FRAME));
        assert_eq!(
            decode_request(&payload).unwrap(),
            Request::InsertData(b"1,a\n")
        );
        let payload = sent(|wire| write_insert_end(wire, MAX_FRAME));
        assert_eq!(decode_request(&payload).unwrap(), Request::InsertEnd);
    }

    #[test]
    fn text_and_boolean_query_settings_round_trip() {
        let settings = vec![
            coordinator::parse_query_setting("max_workers", "2").unwrap(),
            coordinator::parse_query_setting("regexp_pattern", "id: (.*)").unwrap(),
            coordinator::parse_query_setting("regexp_skip_unmatched_lines", "1").unwrap(),
            coordinator::parse_query_setting("arrow_compression", "none").unwrap(),
        ];
        let payload =
            sent(|wire| write_query_settings_with_limit(wire, "SELECT 1", &settings, MAX_FRAME));
        let Request::QueryWithSettings {
            sql,
            settings: decoded,
        } = decode_request(&payload).unwrap()
        else {
            panic!("expected query settings")
        };
        assert_eq!(sql, "SELECT 1");
        assert_eq!(decoded.len(), settings.len());
        assert_eq!(decoded[0], settings[0]);
        assert_eq!(decoded[1], settings[1]);
        assert_eq!(decoded[2].name, "regexp_skip_unmatched_lines");
        assert!(matches!(
            decoded[2].value,
            coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
                value: coordinator_sql::NumberValue::UInt64(1),
                ..
            })
        ));
        assert_eq!(decoded[3], settings[3]);

        for value in [
            coordinator_sql::Literal::number(1),
            coordinator_sql::Literal::Text("x".to_owned()),
        ] {
            let long_name = coordinator_sql::Setting {
                name: "x".repeat(0x8000),
                value,
            };
            assert!(
                write_query_settings_with_limit(
                    &mut Vec::new(),
                    "SELECT 1",
                    &[long_name],
                    MAX_FRAME
                )
                .is_err()
            );
        }
    }

    #[test]
    fn completion_request_round_trips() {
        let payload = sent(|wire| write_completion_request(wire, "SELECT * FROM us", 16));
        assert_eq!(payload, b"\x01\x00\x00\x00\x10SELECT * FROM us");
        assert_eq!(
            decode_request(&payload).unwrap(),
            Request::Complete {
                text: "SELECT * FROM us",
                cursor: 16
            }
        );
    }

    #[test]
    fn hello_round_trips() {
        let payload = sent(|wire| {
            write_hello_with_metadata(
                wire,
                "cli",
                "0.1.0",
                "alice",
                "secret",
                "default",
                ClientMetadata {
                    os_user: "os",
                    client_hostname: "host",
                    client_agent: "agent",
                    client_revision: 42,
                },
            )
        });
        assert_eq!(
            payload,
            b"\x02\x00\x00\x00\x16\x00\x00\x050.1.0\x00\x03cli\
              \x00\x02\x00\x04\x00\x05\x00\x00\x00\x00\x00\x00\x00\x2a\
              oshostagent\x00\x05alice\x00\x06secretdefault"
        );
        let hello = Request::Hello {
            protocol: PROTOCOL_VERSION,
            flags: 0,
            client_version: "0.1.0",
            client_name: "cli",
            os_user: "os",
            client_hostname: "host",
            client_agent: "agent",
            client_revision: 42,
            user: "alice",
            password: "secret",
            database: "default",
        };
        assert_eq!(decode_request(&payload).unwrap(), hello);

        let response = hello_response("0.1.0", "data", MAX_FRAME as u32);
        assert_eq!(
            response,
            b"\x00\x00\x00\x00\x16\x01\x00\x00\x00\x00\x050.1.0data"
        );
        let hello = ServerHello {
            protocol: PROTOCOL_VERSION,
            max_message_size: MAX_FRAME as u32,
            version: "0.1.0",
            database: "data",
        };
        assert_eq!(decode_hello(&response[1..]), Some(hello));
        // A database name may be empty; a version that runs past the body may not.
        assert_eq!(
            decode_hello(&hello_response("0.1.0", "", MAX_FRAME as u32)[1..])
                .map(|hello| hello.database),
            Some("")
        );
        assert_eq!(decode_hello(&hello_response("0.1.0", "", 0)[1..]), None);
        assert_eq!(decode_hello(b"\x00\x00\x00\x01\x00\x090.1.0"), None);
        assert_eq!(decode_hello(b"\x00\x00\x00\x01\x00"), None);
    }

    #[test]
    fn an_old_hello_is_identified_by_version_before_its_layout() {
        let payload = [2, 0, 0, 0, 10];
        let hello = decode_request(&payload).unwrap();
        assert!(matches!(
            hello,
            Request::Hello {
                protocol: 10,
                user: "",
                password: "",
                database: "",
                ..
            }
        ));
    }

    #[test]
    fn malformed_requests_are_protocol_errors() {
        for (payload, message) in [
            (&b""[..], "empty request"),
            (b"\x7fSELECT 1", "unknown request kind"),
            (b"\x0aextra", "invalid node status request"),
            (b"\x00\xFF", "SQL must be UTF-8"),
            (b"\x01\x00\x00", "invalid completion request"),
            // The cursor is past the end, then inside the two-byte `é`.
            (b"\x01\x00\x00\x00\x04sel", "invalid completion request"),
            (
                "\x01\x00\x00\x00\x01é".as_bytes(),
                "invalid completion request",
            ),
            (b"\x02\x00\x00", "invalid hello request"),
            (b"\x02\x00\x00\x00\x16", "invalid hello request"),
            (b"\x02\x00\x00\x00\x16\x00\xFF", "invalid hello request"),
            (
                b"\x02\x00\x00\x00\x16\x00\x00\x010",
                "invalid hello request",
            ),
            (
                b"\x02\x00\x00\x00\x16\x00\x00\x010\x00\x01\xFF",
                "invalid hello request",
            ),
            (b"\x08\x00\x00", "invalid history request"),
            (
                b"\x09\x00\x00\x00\x01\x00\x00\x00\x05hi",
                "invalid history request",
            ),
            (b"\x0a\x00", "invalid node status request"),
        ] {
            let error = decode_request(payload).unwrap_err();
            assert_eq!(
                error.error_code(),
                ErrorCode::ProtocolError,
                "{payload:?}: {error:?}"
            );
            assert_eq!(error.message(), message, "{payload:?}");
        }
    }

    #[test]
    fn oversized_requests_are_not_sent() {
        let sql = "x".repeat(MAX_FRAME);
        let mut wire = Vec::new();
        let error = write_query(&mut wire, &sql).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(Error::from(error).error_code(), ErrorCode::RequestTooLarge);
        assert!(wire.is_empty());
        let error = write_completion_request(&mut wire, &sql, 0).unwrap_err();
        assert_eq!(Error::from(error).error_code(), ErrorCode::RequestTooLarge);
        assert!(wire.is_empty());
    }

    #[test]
    fn frames_of_exactly_the_limit_round_trip() {
        let payload = vec![7; MAX_FRAME];
        let mut wire = Vec::new();
        write_frame(&mut wire, &payload).unwrap();
        assert_eq!(wire.len(), 4 + MAX_FRAME);
        assert_eq!(read_frame(&mut wire.as_slice()).unwrap(), Some(payload));

        // The longest query: the kind byte plus `MAX_FRAME - 1` bytes of SQL.
        let sql = "x".repeat(MAX_FRAME - 1);
        let mut wire = Vec::new();
        write_query(&mut wire, &sql).unwrap();
        let request = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(decode_request(&request).unwrap(), Request::Query(&sql));
    }

    #[test]
    fn oversized_frames_are_protocol_errors() {
        // A header that announces one byte more than the limit; the payload is not read.
        let header = (MAX_FRAME as u32 + 1).to_be_bytes();
        let error = read_frame(&mut header.as_slice()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        let error = Error::from(error);
        assert_eq!(error.error_code(), ErrorCode::ProtocolError);
        assert_eq!(error.message(), frame_too_large(MAX_FRAME));

        let mut wire = Vec::new();
        let error = write_frame(&mut wire, &vec![0; MAX_FRAME + 1]).unwrap_err();
        assert_eq!(Error::from(error).error_code(), ErrorCode::ResponseTooLarge);
        assert!(wire.is_empty());

        let header = ((MIN_FRAME + 1) as u32).to_be_bytes();
        let error = read_frame_with_limit(&mut header.as_slice(), MIN_FRAME).unwrap_err();
        assert_eq!(Error::from(error).message(), frame_too_large(MIN_FRAME));
        let error =
            write_query_with_limit(&mut wire, &"x".repeat(MIN_FRAME), MIN_FRAME).unwrap_err();
        assert_eq!(Error::from(error).error_code(), ErrorCode::RequestTooLarge);
        assert!(wire.is_empty());
    }

    #[test]
    fn completion_response_round_trips() {
        let candidates = ["users".to_owned(), "usage".to_owned()];
        let payload = completion_response(14, &candidates);
        assert_eq!(payload, b"\x00\x00\x00\x00\x0Eusers\nusage");
        assert_eq!(
            decode_completion(&payload[1..]),
            Some((14, vec!["users", "usage"]))
        );
        let empty = completion_response(3, &[]);
        assert_eq!(decode_completion(&empty[1..]), Some((3, vec![])));
        assert_eq!(decode_completion(b"\x00\x00"), None);
    }

    #[test]
    fn history_frames_round_trip_and_respect_limit() {
        let mut wire = Vec::new();
        write_history_load_with_limit(&mut wire, 250, MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::HistoryLoad { limit: 250 }
        );

        let entries = vec!["SELECT 1,\n  2".to_owned(), "help exit".to_owned()];
        wire.clear();
        write_history_append_with_limit(&mut wire, &entries, MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::HistoryAppend(vec!["SELECT 1,\n  2", "help exit"])
        );

        let full = history_response_with_limit(&entries, MAX_FRAME);
        assert_eq!(full[0], STATUS_OK);
        assert_eq!(
            decode_history(&full[1..]),
            Some(vec!["SELECT 1,\n  2", "help exit"])
        );

        // A small frame limit keeps only the newest entries that fit.
        let trimmed = history_response_with_limit(&entries, 5 + 4 + "help exit".len());
        assert_eq!(decode_history(&trimmed[1..]), Some(vec!["help exit"]));
        assert_eq!(decode_history(b"\x00\x00"), None);
    }

    /** Every row of `result`, decoded. */
    fn decoded_rows(result: &ResultSet<'_>) -> Vec<Vec<Value>> {
        let mut rows = result.rows();
        let mut row = Vec::new();
        let mut all = Vec::new();
        while rows.next_into(&mut row) {
            all.push(row.clone());
        }
        all
    }

    /** A result set of `columns` named by their types' names, holding `rows`. */
    fn result(columns: &[(&str, &str)], rows: Vec<Vec<Value>>) -> QueryResult {
        QueryResult {
            columns: columns.iter().map(|(name, _)| name.to_string()).collect(),
            types: columns
                .iter()
                .map(|(_, ty)| DataType::from_name(ty).unwrap())
                .collect(),
            rows,
        }
    }

    #[test]
    fn result_response_round_trips() {
        let one = result(&[("one", "UInt8")], vec![vec![Value::UInt64(1)]]);
        let payload = result_response(&one).unwrap();
        assert_eq!(payload, b"\x00\x01\x03one\x05UInt8\x01\x01");

        let typed = result(
            &[
                ("i", "Int16"),
                ("café", "Nullable(String)"),
                ("d", "DateTime('UTC')"),
                ("a", "Array(Nullable(Float32))"),
            ],
            vec![
                vec![
                    Value::Int64(-300),
                    Value::string("a\tb"),
                    Value::UInt64(0),
                    Value::Array(Box::new([])),
                ],
                vec![
                    Value::Int64(i64::from(i16::MAX)),
                    Value::Null,
                    Value::UInt64(u64::from(u32::MAX)),
                    Value::Array(Box::new([Value::Float64(0.5), Value::Null])),
                ],
            ],
        );
        let payload = result_response(&typed).unwrap();
        assert_eq!(payload[0], STATUS_OK);
        let decoded = decode_result(&payload[1..]).unwrap();
        assert_eq!(decoded.columns, ["i", "café", "d", "a"]);
        assert_eq!(decoded.types, typed.types);
        assert_eq!(decoded.row_count, 2);
        assert_eq!(decoded_rows(&decoded), typed.rows);
        // The cursor starts over on every call.
        assert_eq!(decoded_rows(&decoded).len(), 2);

        let statement = result_response(&result(&[], Vec::new())).unwrap();
        assert_eq!(statement, b"\x00\x00");
        let decoded = decode_result(&statement[1..]).unwrap();
        assert!(decoded.columns.is_empty());
        assert_eq!(decoded.row_count, 0);
    }

    #[test]
    fn results_that_break_their_contract_are_internal_errors() {
        // A value that is not one of its column's type, and a type missing for a column.
        let mismatch = result(&[("n", "UInt8")], vec![vec![Value::string("x")]]);
        assert_eq!(
            result_response(&mismatch).unwrap_err().error_code(),
            ErrorCode::InternalError
        );
        let untyped = QueryResult {
            columns: vec!["n".to_owned()],
            types: Vec::new(),
            rows: Vec::new(),
        };
        assert_eq!(
            result_response(&untyped).unwrap_err().error_code(),
            ErrorCode::InternalError
        );
    }

    #[test]
    fn malformed_results_are_rejected() {
        // A truncated name, a name that is not UTF-8, a missing type, an unknown type.
        assert!(decode_result(b"").is_none());
        assert!(decode_result(b"\x01\x03on").is_none());
        assert!(decode_result(b"\x01\x01\xFF\x05UInt8").is_none());
        assert!(decode_result(b"\x01\x03one").is_none());
        assert!(decode_result(b"\x01\x03one\x05UInt9").is_none());
        // A truncated row, a row that stores two columns of one, and a row whose
        // fixed region is shorter than its UInt8.
        assert!(decode_result(b"\x01\x03one\x05UInt8\x03\x04\x01").is_none());
        assert!(decode_result(b"\x01\x03one\x05UInt8\x03\x08\x01\x01").is_none());
        assert!(decode_result(b"\x01\x03one\x05UInt8\x00").is_none());
    }

    #[test]
    fn error_response_round_trips() {
        let error = Error::new(ErrorCode::UnknownTable, "Unknown table t");
        let payload = error_response(&error);
        let text = "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table t";
        assert_eq!(
            payload,
            [&[STATUS_ERROR, 0x03, 0xEA][..], text.as_bytes()].concat()
        );
        assert_eq!(decode_error(&payload[1..]), Some((1002, text)));
        // A code this build does not know is returned as sent.
        assert_eq!(
            decode_error(
                b"\x27\x0FCoordinatorDB::Exception [code=9999 name=SOME_LATER_CODE]: later"
            ),
            Some((
                9999,
                "CoordinatorDB::Exception [code=9999 name=SOME_LATER_CODE]: later"
            ))
        );
        assert_eq!(decode_error(b"\x03"), None);
        assert_eq!(decode_error(b"\x03\xEA\xFF"), None);
    }

    #[test]
    fn oversized_results_become_an_error() {
        let row = vec![Value::String(vec![0; 1024 * 1024].into())];
        let error = result_response(&result(&[("b", "String")], vec![row; 17])).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::ResponseTooLarge);
        assert_eq!(error.message(), result_too_large(MAX_FRAME));
    }

    #[test]
    fn oversized_error_texts_become_a_response_too_large_error() {
        // The largest message that still fits: the payload is exactly MAX_FRAME bytes.
        let wrapper = Error::new(ErrorCode::SyntaxError, "").to_string().len();
        let fits = Error::new(
            ErrorCode::SyntaxError,
            "x".repeat(MAX_FRAME - ERROR_HEADER - wrapper),
        );
        let payload = error_response(&fits);
        assert_eq!(payload.len(), MAX_FRAME);
        assert_eq!(
            decode_error(&payload[1..]).map(|(code, _)| code),
            Some(1001)
        );

        let huge = Error::new(
            ErrorCode::SyntaxError,
            "x".repeat(MAX_FRAME - ERROR_HEADER - wrapper + 1),
        );
        let payload = error_response(&huge);
        let text = "CoordinatorDB::Exception [code=5003 name=RESPONSE_TOO_LARGE]: \
                    the text of error 1001 (SYNTAX_ERROR) exceeds the 16 MiB response limit";
        assert_eq!(decode_error(&payload[1..]), Some((5003, text)));
    }

    #[test]
    fn node_status_payload_round_trips() {
        let status = NodeStatusPayload {
            free_bytes: 123_456_789,
            total_bytes: 999_000_000,
            readonly: true,
            node_id: "node-2".to_owned(),
            server_version: "0.1.7".to_owned(),
            extra: vec![("zone".to_owned(), "eu-west".to_owned())],
        };
        let encoded = node_status_response(&status);
        assert_eq!(encoded[0], STATUS_OK);
        let decoded = decode_node_status(&encoded[1..]).expect("decode node status");
        assert_eq!(decoded, status);
        assert_eq!(decode_node_status(&encoded[1..10]), None);

        // A multi-byte UTF-8 string longer than u16::MAX must truncate on a char boundary.
        let wide = "é".repeat(usize::from(u16::MAX));
        let truncated = NodeStatusPayload {
            node_id: wide,
            ..status
        };
        let encoded = node_status_response(&truncated);
        let decoded = decode_node_status(&encoded[1..]).expect("valid UTF-8 truncation");
        assert!(decoded.node_id.len() <= usize::from(u16::MAX));
    }

    #[test]
    fn replication_frames_round_trip() {
        let hs_frame = sent(|w| write_repl_handshake(w, "node-2", "node-2", 3, 100, 10, MAX_FRAME));
        assert_eq!(
            decode_request(&hs_frame).unwrap(),
            Request::ReplHandshake {
                shard_id: "node-2",
                primary_id: "node-2",
                epoch: 3,
                head_lsn: 100,
                min_lsn: 10,
            }
        );
        let hs_reply = ReplHandshakeReply {
            replica_id: "node-2-r1".to_owned(),
            epoch: 3,
            applied_lsn: 42,
            needs_bootstrap: true,
        };
        let hs_resp = repl_handshake_response(&hs_reply);
        assert_eq!(hs_resp[0], STATUS_OK);
        assert_eq!(
            decode_repl_handshake_response(&hs_resp[1..]),
            Some(hs_reply)
        );

        let entry_frame =
            sent(|w| write_repl_entry(w, 3, 43, true, true, b"payload-bytes", MAX_FRAME));
        assert_eq!(
            decode_request(&entry_frame).unwrap(),
            Request::ReplEntry {
                epoch: 3,
                lsn: 43,
                ack_durable: true,
                has_files: true,
                entry_bytes: b"payload-bytes",
            }
        );

        let chunk_frame = sent(|w| {
            write_repl_chunk(w, 777, "all_1_1_0", "id.bin", 128, 256, b"chunk", MAX_FRAME)
        });
        assert_eq!(
            decode_request(&chunk_frame).unwrap(),
            Request::ReplChunk {
                table_id: 777,
                part_name: "all_1_1_0",
                rel_path: "id.bin",
                offset: 128,
                total_len: 256,
                data: b"chunk",
            }
        );

        let blob = coordinator_files::RemoteBlobRef {
            bucket_identity: "r2:https://acc.r2.cloudflarestorage.com:b/p".to_owned(),
            disk_name: "r2_cold".to_owned(),
            blob_id: 0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10,
            remote_key: "p/blobs/01/0102030405060708090a0b0c0d0e0f10.blob".to_owned(),
            size: 1_048_576,
            crc32c: 0xABCD_1234,
        };
        let encoded_blob = encode_remote_blob_ref(&blob);
        assert_eq!(decode_remote_blob_ref(&encoded_blob), Some(blob));
        let blob_frame =
            sent(|w| write_repl_blob_ref(w, 777, "all_1_1_0", "id.bin", &encoded_blob, MAX_FRAME));
        assert_eq!(
            decode_request(&blob_frame).unwrap(),
            Request::ReplBlobRef {
                table_id: 777,
                part_name: "all_1_1_0",
                rel_path: "id.bin",
                blob_ref: &encoded_blob,
            }
        );

        let digest = [0xAB; 32];
        let commit_frame = sent(|w| write_repl_commit(w, 3, 43, true, &digest, MAX_FRAME));
        assert_eq!(
            decode_request(&commit_frame).unwrap(),
            Request::ReplCommit {
                epoch: 3,
                lsn: 43,
                ack_durable: true,
                sha256: digest,
            }
        );
        let ack = repl_ack_response(3, 43);
        assert_eq!(ack[0], STATUS_OK);
        assert_eq!(decode_repl_ack(&ack[1..]), Some((3, 43)));

        let bs_begin =
            sent(|w| write_repl_bootstrap_begin(w, "node-2", 3, 100, b"catalog", MAX_FRAME));
        assert_eq!(
            decode_request(&bs_begin).unwrap(),
            Request::ReplBootstrapBegin {
                shard_id: "node-2",
                epoch: 3,
                snapshot_lsn: 100,
                catalog_blob: b"catalog",
            }
        );
        let bs_file = sent(|w| {
            write_repl_bootstrap_file(
                w,
                0,
                777,
                "all_1_5_1",
                "meta",
                0,
                5,
                true,
                b"hello",
                MAX_FRAME,
            )
        });
        assert_eq!(
            decode_request(&bs_file).unwrap(),
            Request::ReplBootstrapFile {
                kind: 0,
                table_id: 777,
                part_name: "all_1_5_1",
                rel_path: "meta",
                offset: 0,
                total_len: 5,
                finish_part: true,
                data: b"hello",
            }
        );
        let bs_end = sent(|w| write_repl_bootstrap_end(w, 3, 100, &digest, MAX_FRAME));
        assert_eq!(
            decode_request(&bs_end).unwrap(),
            Request::ReplBootstrapEnd {
                epoch: 3,
                snapshot_lsn: 100,
                sha256: digest,
            }
        );
    }

    #[test]
    fn query_stream_request_header_batch_chunking_and_end_roundtrip() {
        let req = sent(|w| write_query_stream_with_limit(w, "SELECT id, s FROM t", MAX_FRAME));
        assert_eq!(
            decode_request(&req).unwrap(),
            Request::QueryStream("SELECT id, s FROM t")
        );

        let settings = vec![coordinator_sql::Setting {
            name: "max_threads".to_owned(),
            value: coordinator_sql::Literal::number(2u64),
        }];
        let req_s = sent(|w| {
            write_query_stream_settings_with_limit(w, "SELECT id FROM t", &settings, MAX_FRAME)
        });
        assert_eq!(
            decode_request(&req_s).unwrap(),
            Request::QueryStreamWithSettings {
                sql: "SELECT id FROM t",
                settings,
            }
        );

        let cols = vec!["id".to_owned(), "payload".to_owned()];
        let types = vec![DataType::UInt64, DataType::String];
        let hdr = stream_header_response(&cols, &types, MAX_FRAME).unwrap();
        assert_eq!(hdr[0], STATUS_STREAM_HEADER);
        assert_eq!(decode_stream_header(&hdr[1..]), Some((cols, types.clone())));

        // Force multiple STATUS_STREAM_BATCH frames with a tight frame ceiling (2048 bytes).
        let rows: Vec<Vec<Value>> = (0..50u64)
            .map(|i| vec![Value::UInt64(i), Value::string("x".repeat(120))])
            .collect();
        let mut frames = Vec::new();
        emit_stream_batch_frames(&types, &rows, 2048, |frame| {
            assert_eq!(frame[0], STATUS_STREAM_BATCH);
            assert!(frame.len() <= 2048, "chunk exceeded limit: {}", frame.len());
            frames.push(frame.to_vec());
            Ok(())
        })
        .unwrap();
        assert!(
            frames.len() >= 3,
            "expected multiple frames, got {}",
            frames.len()
        );

        let mut decoded = Vec::new();
        for f in &frames {
            decoded.extend(decode_stream_batch(&f[1..], &types).unwrap());
        }
        assert_eq!(decoded, rows);

        let end = stream_end_response();
        assert_eq!(end, vec![STATUS_STREAM_END]);
    }

    #[test]
    fn query_params_prepare_execute_deallocate_round_trip() {
        let mut params = QueryParams::positional_typed([
            (Value::Int64(-42), DataType::Int64),
            (
                Value::Null,
                DataType::Nullable(std::sync::Arc::new(DataType::String)),
            ),
        ]);
        params.named.insert(
            "tag".into(),
            ParamValue::typed(Value::string("v16"), DataType::String),
        );
        params
            .named
            .insert("opt".into(), ParamValue::untyped(Value::Null));

        // REQUEST_QUERY_PARAMS
        let mut buf = Vec::new();
        write_query_params_with_limit(&mut buf, "SELECT $1, :tag", &params, &[], MAX_FRAME)
            .unwrap();
        let frame = read_frame(&mut buf.as_slice()).unwrap().unwrap();
        assert_eq!(frame[0], REQUEST_QUERY_PARAMS);
        match decode_request(&frame).unwrap() {
            Request::QueryParams {
                sql,
                params: decoded,
                settings,
            } => {
                assert_eq!(sql, "SELECT $1, :tag");
                assert!(settings.is_empty());
                assert_eq!(decoded, params);
            }
            other => panic!("expected QueryParams, got {other:?}"),
        }

        // REQUEST_PREPARE
        buf.clear();
        write_prepare_with_limit(
            &mut buf,
            "get_user",
            &["Int64", "String"],
            "SELECT * FROM users WHERE id = $1 AND name = $2",
            MAX_FRAME,
        )
        .unwrap();
        let frame = read_frame(&mut buf.as_slice()).unwrap().unwrap();
        assert_eq!(frame[0], REQUEST_PREPARE);
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::Prepare {
                name: "get_user",
                param_types: vec!["Int64", "String"],
                sql: "SELECT * FROM users WHERE id = $1 AND name = $2",
            }
        );

        // REQUEST_EXECUTE
        buf.clear();
        write_execute_with_limit(&mut buf, "get_user", &params, MAX_FRAME).unwrap();
        let frame = read_frame(&mut buf.as_slice()).unwrap().unwrap();
        assert_eq!(frame[0], REQUEST_EXECUTE);
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::Execute {
                name: "get_user",
                params: params.clone(),
            }
        );

        // REQUEST_DEALLOCATE (named and ALL)
        buf.clear();
        write_deallocate_with_limit(&mut buf, Some("get_user"), MAX_FRAME).unwrap();
        let frame = read_frame(&mut buf.as_slice()).unwrap().unwrap();
        assert_eq!(frame[0], REQUEST_DEALLOCATE);
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::Deallocate {
                name: Some("get_user"),
            }
        );

        buf.clear();
        write_deallocate_with_limit(&mut buf, None, MAX_FRAME).unwrap();
        let frame = read_frame(&mut buf.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::Deallocate { name: None }
        );
    }

    #[test]
    fn v17_stream_blocks_and_shuffle_rpc_frames_round_trip() {
        let schema = Arc::new(BlockSchema::new(vec![DataType::UInt64, DataType::String]));
        let rows: Vec<Vec<Value>> = (0..64u64)
            .map(|i| vec![Value::UInt64(i), Value::string(format!("val-{i:020}"))])
            .collect();
        let block = Block::from_rows(Arc::clone(&schema), rows.clone()).unwrap();

        let mut frames = Vec::new();
        emit_stream_block_frames(&block, WireCompression::Lz4, 512, |frame| {
            assert_eq!(frame[0], STATUS_STREAM_BLOCK);
            assert!(frame.len() <= 512);
            frames.push(frame.to_vec());
            Ok(())
        })
        .unwrap();
        assert!(!frames.is_empty());

        let mut decoded_rows = Vec::new();
        for f in &frames {
            let part = decode_stream_block(&schema, &f[1..], &MemoryTracker::unlimited()).unwrap();
            decoded_rows.extend(part.to_rows().unwrap());
        }
        assert_eq!(decoded_rows, rows);

        let mut wire = Vec::new();
        write_table_stats_with_limit(&mut wire, "analytics", "events", MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::TableStats {
                db: "analytics",
                table: "events",
            }
        );

        let stats_resp = table_stats_response(Some(TableStatsSnapshot {
            rows: 42,
            bytes: 4096,
        }));
        assert_eq!(
            decode_table_stats(&stats_resp[1..]).unwrap(),
            Some(TableStatsSnapshot {
                rows: 42,
                bytes: 4096,
            })
        );

        let prep = ShufflePrepareRequest {
            exchange_id: 0xDEAD_BEEF_1234,
            inputs: vec![ShuffleInputSpec {
                input_idx: 0,
                expected_senders: 3,
                types: vec![DataType::UInt64, DataType::String],
            }],
            buffer_bytes: 1024 * 1024,
            timeout_ms: 15_000,
        };
        wire.clear();
        write_shuffle_prepare_with_limit(&mut wire, &prep, MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::ShufflePrepare(prep)
        );

        let mut stats = ClusterStats::new();
        stats.insert(
            ("default".to_owned(), "t".to_owned()),
            TableStatsSnapshot {
                rows: 1_000,
                bytes: 65_536,
            },
        );
        let cfg = DagPlanConfig {
            shard_count: 3,
            broadcast_threshold_bytes: 16 * 1024 * 1024,
            join_mode: DagJoinMode::Auto,
            group_by_mode: DagGroupByMode::Auto,
            optimizer: PlannerSettings {
                read_merged_final: true,
                ..PlannerSettings::default()
            },
        };
        let scatter = DagStageScatterRequest {
            exchange_id: 0xDEAD_BEEF_1234,
            stage_id: 1,
            catalog_version: 7,
            plan_fingerprint: 0xABCD_EF01_2345_6789,
            sender_id: "s1".to_owned(),
            current_db: "default".to_owned(),
            sql: "SELECT id, name FROM default.t".to_owned(),
            params: QueryParams::empty(),
            cluster_stats: stats.clone(),
            dag_config: cfg,
            outputs: vec![DagStageOutputTarget {
                input_idx: 0,
                mode: ShuffleMode::HashPartition {
                    key_columns: vec![0],
                    key_collations: vec![coordinator_types::Collation::Binary],
                    null_policy: NullKeyPolicy::KeepLocal(1),
                },
                target_shard_ids: vec!["s1".to_owned(), "s2".to_owned()],
                emit_columns: Some(2),
            }],
            consumed_inputs: vec![],
            compression: WireCompression::Zstd,
            settings: Vec::new(),
            gtx_id: Some(0x1122_3344_5566_7788_99AA_BBCC_DDEE_FF00),
            identity: None,
        };
        wire.clear();
        write_dag_stage_scatter_with_limit(&mut wire, &scatter, MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::DagStageScatter(scatter)
        );

        let stage = DagStageStreamRequest {
            exchange_id: 0xDEAD_BEEF_1234,
            stage_id: 2,
            catalog_version: 7,
            plan_fingerprint: 0xABCD_EF01_2345_6789,
            current_db: "default".to_owned(),
            sql: "SELECT id, count() FROM default.t GROUP BY id".to_owned(),
            params: QueryParams::empty(),
            cluster_stats: stats,
            dag_config: cfg,
            consumed_inputs: vec![0],
            settings: Vec::new(),
            gtx_id: None,
            identity: None,
        };
        wire.clear();
        write_dag_stage_stream_with_limit(&mut wire, &stage, MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::DagStageStream(stage)
        );

        wire.clear();
        write_shuffle_eof_with_limit(&mut wire, 0xDEAD_BEEF_1234, 0, "s1", MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::ShuffleEof {
                exchange_id: 0xDEAD_BEEF_1234,
                input_idx: 0,
                sender_id: "s1",
            }
        );

        wire.clear();
        write_shuffle_abort_with_limit(&mut wire, 0xDEAD_BEEF_1234, "cancelled", MAX_FRAME)
            .unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::ShuffleAbort {
                exchange_id: 0xDEAD_BEEF_1234,
                reason: "cancelled",
            }
        );
    }

    #[test]
    fn tx_rpc_frames_roundtrip() {
        let gtx_id = 0xA1B2_C3D4_E5F6_0718_293A_4B5C_6D7E_8F90u128;
        let mut wire = Vec::new();

        write_tx_begin_with_limit(&mut wire, gtx_id, true, "shop", 30_000, MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::TxBegin {
                gtx_id,
                read_only: true,
                current_db: "shop",
                idle_timeout_ms: 30_000,
            }
        );

        wire.clear();
        write_tx_query_with_limit(
            &mut wire,
            gtx_id,
            "shop",
            "INSERT INTO t VALUES (1)",
            &[],
            None,
            MAX_FRAME,
        )
        .unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::TxQuery {
                gtx_id,
                current_db: "shop",
                sql: "INSERT INTO t VALUES (1)",
                settings: Vec::new(),
                identity: None,
            }
        );

        wire.clear();
        write_tx_query_stream_with_limit(
            &mut wire,
            gtx_id,
            "shop",
            "SELECT id FROM t",
            &[],
            None,
            MAX_FRAME,
        )
        .unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::TxQueryStream {
                gtx_id,
                current_db: "shop",
                sql: "SELECT id FROM t",
                settings: Vec::new(),
                identity: None,
            }
        );

        wire.clear();
        let shard_identity = coordinator::ExecutionIdentity {
            user: "alice".to_owned(),
            active_roles: coordinator::ActiveRoleSet::Named(vec!["analyst".to_owned()]),
            access_version: 42,
        };
        write_tx_insert_with_limit(
            &mut wire,
            gtx_id,
            "shop",
            "INSERT INTO t",
            "TSV",
            &[],
            Some(&shard_identity),
            MAX_FRAME,
        )
        .unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::TxInsert {
                gtx_id,
                current_db: "shop",
                prefix: "INSERT INTO t",
                format: "TSV",
                settings: Vec::new(),
                identity: Some(shard_identity.clone()),
            }
        );

        wire.clear();
        write_shard_insert_with_limit(
            &mut wire,
            "INSERT INTO t",
            "TSV",
            &[],
            Some(&shard_identity),
            MAX_FRAME,
        )
        .unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::ShardInsert {
                prefix: "INSERT INTO t",
                format: "TSV",
                settings: Vec::new(),
                identity: Some(shard_identity),
            }
        );

        for op in [
            TxSavepointOp::Create,
            TxSavepointOp::RollbackTo,
            TxSavepointOp::Release,
        ] {
            wire.clear();
            write_tx_savepoint_with_limit(&mut wire, gtx_id, op, "sp1", MAX_FRAME).unwrap();
            let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
            assert_eq!(
                decode_request(&frame).unwrap(),
                Request::TxSavepoint {
                    gtx_id,
                    op,
                    name: "sp1",
                }
            );
        }

        wire.clear();
        write_tx_prepare_with_limit(&mut wire, gtx_id, 10_000, MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::TxPrepare {
                gtx_id,
                timeout_ms: 10_000,
            }
        );

        wire.clear();
        write_tx_commit_with_limit(&mut wire, gtx_id, MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::TxCommit { gtx_id }
        );

        wire.clear();
        write_tx_abort_with_limit(&mut wire, gtx_id, MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(decode_request(&frame).unwrap(), Request::TxAbort { gtx_id });

        assert!(decode_tx_prepare_response(&tx_prepare_response(true)).unwrap());
        assert!(!decode_tx_prepare_response(&tx_prepare_response(false)).unwrap());
        let err_frame = error_response(&Error::new(
            ErrorCode::TransactionConflict,
            "write conflict",
        ));
        let decoded_err = decode_tx_prepare_response(&err_frame).unwrap_err();
        assert_eq!(decoded_err.error_code(), ErrorCode::TransactionConflict);
    }

    #[test]
    fn backup_shard_restore_shard_and_kill_backup_frames_roundtrip() {
        let mut wire = Vec::new();
        let backup_req = ShardBackupRequest {
            backup_id: "bkp-1".to_owned(),
            catalog_version: 42,
            shard_id: "shard-1".to_owned(),
            subpath: "shards/shard-1".to_owned(),
            base_subpath: Some("shards/shard-1".to_owned()),
            current_db: "analytics".to_owned(),
            canonical_sql: "BACKUP DATABASE analytics TO File('/tmp/bkp')".to_owned(),
        };
        write_backup_shard_with_limit(&mut wire, &backup_req, MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::BackupShard(Box::new(backup_req))
        );

        let bkp_report = ShardBackupResult {
            backup_id: "bkp-1".to_owned(),
            snapshot_lsn: 99,
            files_total: 10,
            files_copied: 7,
            files_reused: 3,
            bytes_total: 4096,
            bytes_written: 2048,
            sequences: Vec::new(),
        };
        let encoded_bkp = backup_shard_response(&bkp_report, MAX_FRAME).unwrap();
        assert_eq!(
            decode_backup_shard_response(&encoded_bkp).unwrap(),
            bkp_report
        );

        wire.clear();
        let restore_req = ShardRestoreRequest {
            restore_id: "rst-1".to_owned(),
            catalog_version: 43,
            shard_id: "shard-1".to_owned(),
            subpaths: vec!["shards/shard-1".to_owned()],
            skip_ddl: true,
            current_db: "analytics".to_owned(),
            canonical_sql: "RESTORE DATABASE analytics FROM File('/tmp/bkp')".to_owned(),
        };
        write_restore_shard_with_limit(&mut wire, &restore_req, MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::RestoreShard(Box::new(restore_req))
        );

        let rst_report = ShardRestoreResult {
            restore_id: "rst-1".to_owned(),
            files_copied: 10,
            bytes_written: 4096,
        };
        let encoded_rst = restore_shard_response(&rst_report, MAX_FRAME).unwrap();
        assert_eq!(
            decode_restore_shard_response(&encoded_rst).unwrap(),
            rst_report
        );

        wire.clear();
        write_kill_backup_with_limit(&mut wire, "bkp-1", MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::KillBackup { backup_id: "bkp-1" }
        );
        assert!(decode_kill_backup_response(&kill_backup_response(true)).unwrap());
        assert!(!decode_kill_backup_response(&kill_backup_response(false)).unwrap());
    }

    #[test]
    fn float64_query_settings_round_trip_and_reject_non_finite() {
        let settings = vec![
            coordinator::parse_query_setting("vector_search_index_fetch_multiplier", "2.5")
                .unwrap(),
            coordinator::parse_query_setting("bm25_global_idf", "1").unwrap(),
            coordinator::parse_query_setting("distributed_search_oversample", "4").unwrap(),
            coordinator::parse_query_setting("distributed_search_two_phase", "0").unwrap(),
            coordinator::parse_query_setting("vector_search_filter_strategy", "postfilter")
                .unwrap(),
        ];
        let payload =
            sent(|wire| write_query_settings_with_limit(wire, "SELECT 1", &settings, MAX_FRAME));
        let Request::QueryWithSettings {
            sql,
            settings: decoded,
        } = decode_request(&payload).unwrap()
        else {
            panic!("expected QueryWithSettings");
        };
        assert_eq!(sql, "SELECT 1");
        assert_eq!(decoded.len(), 5);
        assert_eq!(decoded[0].name, "vector_search_index_fetch_multiplier");
        assert_eq!(
            decoded[0].value,
            coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
                text: "2.5".to_owned(),
                value: coordinator_sql::NumberValue::Float64(2.5),
            })
        );
        assert_eq!(decoded[4].name, "vector_search_filter_strategy");
        assert_eq!(
            decoded[4].value,
            coordinator_sql::Literal::Text("postfilter".to_owned())
        );

        // Non-finite float must be rejected on both encode and decode.
        let bad_setting = vec![coordinator_sql::Setting {
            name: "vector_search_index_fetch_multiplier".to_owned(),
            value: coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
                text: "NaN".to_owned(),
                value: coordinator_sql::NumberValue::Float64(f64::NAN),
            }),
        }];
        let mut wire = Vec::new();
        assert!(
            write_query_settings_with_limit(&mut wire, "SELECT 1", &bad_setting, MAX_FRAME)
                .is_err()
        );

        let mut crafted = vec![REQUEST_QUERY_SETTINGS, 0, 1];
        crafted.extend_from_slice(&(0x4000u16 | 1u16).to_be_bytes());
        crafted.push(b'x');
        crafted.extend_from_slice(&f64::INFINITY.to_be_bytes());
        assert_eq!(
            decode_request(&crafted).unwrap_err().error_code(),
            ErrorCode::ProtocolError
        );

        // Reserved tag 0xC000 must be rejected.
        let mut bad_tag = vec![REQUEST_QUERY_SETTINGS, 0, 1];
        bad_tag.extend_from_slice(&(0xC000u16 | 1u16).to_be_bytes());
        bad_tag.push(b'x');
        bad_tag.extend_from_slice(&0u64.to_be_bytes());
        assert_eq!(
            decode_request(&bad_tag).unwrap_err().error_code(),
            ErrorCode::ProtocolError
        );
    }

    #[test]
    fn distributed_search_rpc_round_trips_and_enforces_bounds() {
        use coordinator::{Bm25GlobalStats, Bm25TermStats};
        use coordinator_cluster::{Bm25TermStatsDto, Bm25TermStatsProbe};
        use std::collections::BTreeMap;

        // 1. REQUEST_SEARCH_TERM_STATS round-trip + response + bounds.
        let term_req = SearchTermStatsRequest {
            database: "default".to_owned(),
            table: "docs".to_owned(),
            catalog_version: 17,
            probes: vec![Bm25TermStatsProbe {
                column: "body".to_owned(),
                query: "rust columnar".to_owned(),
            }],
        };
        let mut wire = Vec::new();
        write_search_term_stats_with_limit(&mut wire, &term_req, MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::SearchTermStats(Box::new(term_req))
        );

        let term_resp = SearchTermStatsResponse {
            stats: vec![Some(Bm25TermStatsDto {
                total_docs: 100,
                total_field_tokens: 1200,
                term_doc_freqs: BTreeMap::from([("rust".to_owned(), 12)]),
            })],
        };
        let encoded_resp = search_term_stats_response(&term_resp, MAX_FRAME).unwrap();
        assert_eq!(
            decode_search_term_stats_response(&encoded_resp).unwrap(),
            term_resp
        );

        // Over-limit probe count rejected before frame serialization.
        let too_many_probes = SearchTermStatsRequest {
            database: "default".to_owned(),
            table: "docs".to_owned(),
            catalog_version: 1,
            probes: (0..=MAX_SEARCH_BRANCHES)
                .map(|i| Bm25TermStatsProbe {
                    column: "body".to_owned(),
                    query: format!("q{i}"),
                })
                .collect(),
        };
        let mut bad_wire = Vec::new();
        assert!(
            write_search_term_stats_with_limit(&mut bad_wire, &too_many_probes, MAX_FRAME).is_err()
        );
        let mut crafted_term = vec![REQUEST_SEARCH_TERM_STATS];
        crafted_term.extend_from_slice(&serde_json::to_vec(&too_many_probes).unwrap());
        assert_eq!(
            decode_request(&crafted_term).unwrap_err().error_code(),
            ErrorCode::InvalidArgument
        );

        // 2. REQUEST_SEARCH_SCATTER round-trip + open/branch header frames.
        let mut global = Bm25GlobalStats::default();
        global.by_column.insert(
            ("body".to_owned(), "rust".to_owned()),
            Arc::new(Bm25TermStats {
                total_docs: 100,
                total_field_tokens: 1500,
                term_doc_freqs: BTreeMap::from([("rust".to_owned(), 25)]),
            }),
        );
        let scatter_req = SearchScatterRequest {
            database: "default".to_owned(),
            table: "docs".to_owned(),
            user: "alice".to_owned(),
            catalog_version: 18,
            branches: vec![
                SearchScatterBranch {
                    branch_id: 0,
                    sql: "SELECT id, bm25(body, 'rust') AS s FROM docs ORDER BY s DESC LIMIT 20"
                        .to_owned(),
                    include_row_locator: true,
                },
                SearchScatterBranch {
                    branch_id: 1,
                    sql: "SELECT id, cosine_distance(v, [1.0, 0.0]) AS d FROM docs ORDER BY d ASC LIMIT 20"
                        .to_owned(),
                    include_row_locator: true,
                },
            ],
            settings: vec![
                coordinator::parse_query_setting("vector_search_index_fetch_multiplier", "3.25")
                    .unwrap(),
                coordinator::parse_query_setting("bm25_global_idf", "1").unwrap(),
            ],
            bm25_global_stats: Some(Arc::new(global)),
            pin_snapshot: true,
            snapshot_ttl_ms: 15_000,
            compression: WireCompression::Zstd,
            identity: None,
        };
        wire.clear();
        write_search_scatter_with_limit(&mut wire, &scatter_req, MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        let Request::SearchScatter(decoded_scatter) = decode_request(&frame).unwrap() else {
            panic!("expected SearchScatter");
        };
        assert_eq!(decoded_scatter.database, scatter_req.database);
        assert_eq!(decoded_scatter.table, scatter_req.table);
        assert_eq!(decoded_scatter.user, scatter_req.user);
        assert_eq!(decoded_scatter.catalog_version, scatter_req.catalog_version);
        assert_eq!(decoded_scatter.branches, scatter_req.branches);
        assert_eq!(
            decoded_scatter.bm25_global_stats,
            scatter_req.bm25_global_stats
        );
        assert!(decoded_scatter.pin_snapshot);
        assert_eq!(decoded_scatter.snapshot_ttl_ms, 15_000);
        assert_eq!(decoded_scatter.compression, WireCompression::Zstd);
        assert_eq!(decoded_scatter.settings.len(), 2);

        let open_frame = search_scatter_open_response(42, 2);
        assert_eq!(decode_search_scatter_open(&open_frame).unwrap(), (42, 2));
        let bad_open = search_scatter_open_response(42, (MAX_SEARCH_BRANCHES + 1) as u16);
        assert_eq!(
            decode_search_scatter_open(&bad_open)
                .unwrap_err()
                .error_code(),
            ErrorCode::ProtocolError
        );

        let br_hdr = search_scatter_branch_header_response(
            1,
            true,
            &["id".to_owned(), "_row_locator".to_owned()],
            &[DataType::UInt64, DataType::UInt128],
            MAX_FRAME,
        )
        .unwrap();
        assert_eq!(br_hdr[0], STATUS_STREAM_HEADER);
        assert_eq!(
            decode_search_scatter_branch_header(&br_hdr[1..]).unwrap(),
            (
                1,
                true,
                vec!["id".to_owned(), "_row_locator".to_owned()],
                vec![DataType::UInt64, DataType::UInt128]
            )
        );

        // 3. REQUEST_FETCH_BY_LOCATOR round-trip + pre-allocation OOM DoS bounds.
        let fetch_req = FetchByLocatorRequest {
            snapshot_token: 99,
            release_snapshot: true,
            compression: WireCompression::Lz4,
            columns: vec![0, 2, 5],
            locators: vec![RowLocator::new(7, 11), RowLocator::new(8, 22)],
        };
        wire.clear();
        write_fetch_by_locator_with_limit(&mut wire, &fetch_req, MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::FetchByLocator(Box::new(fetch_req))
        );

        // Crafted hostile frame claiming > MAX_TWO_PHASE_FETCH_ROWS must fail before allocation.
        let mut hostile_rows = Vec::new();
        hostile_rows.push(REQUEST_FETCH_BY_LOCATOR);
        hostile_rows.extend_from_slice(&1u64.to_be_bytes());
        hostile_rows.push(1);
        hostile_rows.push(1);
        hostile_rows.extend_from_slice(&0u16.to_be_bytes());
        hostile_rows.extend_from_slice(&((MAX_TWO_PHASE_FETCH_ROWS + 1) as u32).to_be_bytes());
        assert_eq!(
            decode_request(&hostile_rows).unwrap_err().error_code(),
            ErrorCode::InvalidArgument
        );

        // Crafted hostile frame claiming > MAX_TWO_PHASE_FETCH_COLUMNS must fail before allocation.
        let mut hostile_cols = Vec::new();
        hostile_cols.push(REQUEST_FETCH_BY_LOCATOR);
        hostile_cols.extend_from_slice(&1u64.to_be_bytes());
        hostile_cols.push(1);
        hostile_cols.push(1);
        hostile_cols.extend_from_slice(&((MAX_TWO_PHASE_FETCH_COLUMNS + 1) as u16).to_be_bytes());
        assert_eq!(
            decode_request(&hostile_cols).unwrap_err().error_code(),
            ErrorCode::InvalidArgument
        );

        // 4. REQUEST_SEARCH_RELEASE_SNAPSHOT round-trip.
        wire.clear();
        write_search_release_snapshot_with_limit(&mut wire, 12345, MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::SearchReleaseSnapshot {
                snapshot_token: 12345
            }
        );
        assert_eq!(
            decode_request(&[REQUEST_SEARCH_RELEASE_SNAPSHOT, 0, 1])
                .unwrap_err()
                .error_code(),
            ErrorCode::ProtocolError
        );
    }

    #[test]
    fn dag_config_round_trips_read_merged_final_flag() {
        for flag in [false, true] {
            let cfg = DagPlanConfig {
                shard_count: 4,
                broadcast_threshold_bytes: 8 * 1024 * 1024,
                join_mode: DagJoinMode::Auto,
                group_by_mode: DagGroupByMode::Auto,
                optimizer: PlannerSettings {
                    read_merged_final: flag,
                    ..PlannerSettings::default()
                },
            };
            let mut buf = Vec::new();
            append_dag_config(&mut buf, &cfg);
            let mut cursor = buf.as_slice();
            let decoded = decode_dag_config(&mut cursor).unwrap();
            assert!(cursor.is_empty());
            assert_eq!(decoded, cfg);
            assert_eq!(decoded.optimizer.read_merged_final, flag);
        }
    }
}
