/*!
 * Transport and local-execution traits decoupling `coordinator-cluster` from concrete
 * TCP/TLS sockets and the SQL engine crate.
 */

use crate::topology::NodeEndpoint;
use coordinator_files::DiskSpace;
use coordinator_sql::Setting;
use coordinator_types::{Error, ErrorCode, QueryResult};

/** Status metrics returned by a remote node's `REQUEST_NODE_STATUS` probe. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NodeStatusInfo {
    pub free_bytes: u64,
    pub total_bytes: u64,
    pub readonly: bool,
    pub node_id: String,
    pub server_version: String,
    pub epoch: u64,
    pub applied_lsn: u64,
    pub lag_ms: u64,
    pub replication_state: String,
}

/** An open streaming formatted `INSERT` session targeting one remote node. */
pub trait RemoteInsertStream: Send {
    /** Forward one raw payload chunk to the remote node. */
    fn send_chunk(&mut self, data: &[u8]) -> Result<(), Error>;

    /** Finish and publish the streaming `INSERT` on the remote node. */
    fn finish(self: Box<Self>) -> Result<(), Error>;
}

/**
 * Network transport used by [`NodeCoordinator`](crate::NodeCoordinator) to communicate
 * with remote nodes and replicas.
 *
 * Implementations must open remote sessions with `HELLO_FLAG_LOCAL_ONLY` so forwarded
 * statements never recurse across meshes.
 */
pub trait NodeTransport: Send + Sync {
    /** Query the remote node's disk capacity, version, and read-only status. */
    fn probe_status(&self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error>;

    /** Execute a SQL statement in `current_db` on `endpoint` with `HELLO_FLAG_LOCAL_ONLY`. */
    fn query(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error>;

    /** Begin a streaming formatted `INSERT` on `endpoint`. */
    fn begin_insert(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteInsertStream>, Error>;

    /** Drop idle connections for `node_id` after a transport failure or offline transition. */
    fn on_node_offline(&self, _node_id: &str) {}

    /** Drop pooled sessions that may still point at a dropped database on `node_id`. */
    fn on_database_dropped(&self, _node_id: &str, _db: &str) {}
}

/**
 * Local SQL session seam passed into [`NodeCoordinator`](crate::NodeCoordinator) per
 * request so the cluster layer stays independent of `coordinator::Connection`.
 */
pub trait LocalExecutor {
    /** Currently selected SQL database on this session. */
    fn current_database(&self) -> &str;

    /** Whether `name` is a session-local `TEMPORARY` table or view. */
    fn has_temporary_object(&self, name: &str) -> bool;

    /**
     * Verify that the current session user is authorized to execute `statement` before any
     * remote shard receives forwarded traffic.
     *
     * # Errors
     *
     * Returns `ACCESS_DENIED` when the session lacks the required privilege.
     */
    fn authorize_statement(&self, _statement: &coordinator_sql::Statement) -> Result<(), Error> {
        Ok(())
    }

    /** Execute `sql` strictly on the local node. */
    fn query_local(&mut self, sql: &str, settings: &[Setting]) -> Result<QueryResult, Error>;

    /** Ingest a `TSV`-encoded batch locally for `INSERT ... SELECT`. */
    fn insert_local_tsv(
        &mut self,
        prefix: &str,
        tsv_bytes: &[u8],
        settings: &[Setting],
    ) -> Result<(), Error>;
}

/** Callback that samples local filesystem free/total disk bytes for the server data dir. */
pub trait LocalDiskProbe: Send + Sync {
    fn disk_space(&self) -> Result<Option<DiskSpace>, Error>;
}

/** Whether `error` indicates a network/connection failure rather than a SQL-level error. */
pub fn is_transport_error(error: &Error) -> bool {
    matches!(
        error.error_code(),
        ErrorCode::IoError | ErrorCode::TimeoutExceeded | ErrorCode::ProtocolError
    )
}

/** Whether `error` means the remote node simply does not have the database or table yet. */
pub fn is_missing_object_error(error: &Error) -> bool {
    matches!(
        error.error_code(),
        ErrorCode::UnknownDatabase | ErrorCode::UnknownTable
    )
}
