/*!
 * Transport and local-execution traits decoupling `coordinator-cluster` from concrete
 * TCP/TLS sockets and the SQL engine crate.
 */

use crate::topology::NodeEndpoint;
use coordinator_files::DiskSpace;
use coordinator_sql::Setting;
use coordinator_storage::DistributedTableProvider;
use coordinator_types::{DataType, Error, ErrorCode, QueryParams, QueryResult, Row};
use std::sync::Arc;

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
 * A pull-based streaming result cursor returned by [`NodeTransport::query_stream`].
 *
 * Streams bounded batches of rows from a remote shard so distributed `JOIN`, CTE,
 * subquery, window, and compound queries are never limited by single-frame message caps.
 */
pub trait RemoteResultStream: Send {
    /** Column names advertised by the remote shard. */
    fn columns(&self) -> &[String];

    /** Static column types advertised by the remote shard. */
    fn types(&self) -> &[DataType];

    /** Pull the next bounded batch of rows (`Ok(None)` at clean EOF). */
    fn next_batch(&mut self) -> Result<Option<Vec<Row>>, Error>;
}

/** In-memory adapter turning a collected [`QueryResult`] into a [`RemoteResultStream`]. */
pub struct CollectedResultStream {
    columns: Vec<String>,
    types: Vec<DataType>,
    rows: Option<Vec<Row>>,
}

impl CollectedResultStream {
    pub fn new(result: QueryResult) -> Self {
        let rows = if result.rows.is_empty() {
            None
        } else {
            Some(result.rows)
        };
        Self {
            columns: result.columns,
            types: result.types,
            rows,
        }
    }
}

impl RemoteResultStream for CollectedResultStream {
    fn columns(&self) -> &[String] {
        &self.columns
    }

    fn types(&self) -> &[DataType] {
        &self.types
    }

    fn next_batch(&mut self) -> Result<Option<Vec<Row>>, Error> {
        Ok(self.rows.take())
    }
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

    /**
     * Execute a read-only SQL query on `endpoint` with `HELLO_FLAG_LOCAL_ONLY` and stream
     * its rows in bounded batches.
     *
     * Defaults to wrapping [`Self::query`] for test doubles; network transports override
     * this with framed streaming (`REQUEST_QUERY_STREAM`).
     */
    fn query_stream(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        let res = self.query(endpoint, current_db, sql, settings)?;
        Ok(Box::new(CollectedResultStream::new(res)))
    }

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

    /** Whether `db.name` resolves to a persistent `VIEW` in the local catalog snapshot. */
    fn is_view(&self, _db: &str, _name: &str) -> bool {
        false
    }

    /** Whether `name` resolves to a persistent aggregate user-defined function (UDAF). */
    fn is_aggregate_udf(&self, _name: &str) -> bool {
        false
    }

    /** Whether this session currently has an active explicit transaction. */
    fn in_transaction(&self) -> bool {
        false
    }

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

    /** Execute parameterized `sql` strictly on the local node. */
    fn query_local_with_params(
        &mut self,
        sql: &str,
        _params: &QueryParams,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        self.query_local(sql, settings)
    }

    /** Execute a prepared statement strictly on the local node. */
    fn execute_prepared_local(
        &mut self,
        _name: &str,
        _params: &QueryParams,
    ) -> Result<QueryResult, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "Prepared statements are not supported by this executor",
        ))
    }

    /**
     * Evaluate `EXECUTE name(args...)`, substitute bound literals into the prepared AST,
     * and return concrete SQL for distributed cluster routing.
     */
    fn expand_prepared_statement(
        &mut self,
        _name: &str,
        _args: &[coordinator_sql::Expr],
    ) -> Result<String, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "Prepared statements are not supported by this executor",
        ))
    }

    /**
     * Resolve prepared statement `name` with pre-bound `params` into concrete SQL for
     * distributed cluster routing.
     */
    fn expand_prepared_with_params(
        &self,
        _name: &str,
        _params: &QueryParams,
    ) -> Result<String, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "Prepared statements are not supported by this executor",
        ))
    }

    /** Substitute `params` into `sql` and return concrete SQL for distributed cluster routing. */
    fn expand_parameterized_sql(&self, sql: &str, _params: &QueryParams) -> Result<String, Error> {
        Ok(sql.to_owned())
    }

    /**
     * Execute `sql` using the local vectorized engine with `provider` wrapping user base
     * tables so scans transparently read local + remote shards.
     */
    fn query_distributed(
        &mut self,
        sql: &str,
        settings: &[Setting],
        provider: Arc<dyn DistributedTableProvider>,
    ) -> Result<QueryResult, Error> {
        let _ = provider;
        self.query_local(sql, settings)
    }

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
