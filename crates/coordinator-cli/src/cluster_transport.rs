/*!
 * Native TCP/TLS transport, per-node secret authentication, and local session adapter
 * bridging `coordinator-cli` to [`coordinator_cluster`].
 */

use crate::VERSION;
use crate::log::{Level, Logger};
use crate::protocol::{
    ClientMetadata, HELLO_FLAG_LOCAL_ONLY, PROTOCOL_VERSION, STATUS_ERROR, STATUS_OK,
    STATUS_STREAM_BATCH, STATUS_STREAM_END, STATUS_STREAM_HEADER, decode_error, decode_hello,
    decode_node_status, decode_result, decode_stream_batch, decode_stream_header,
    read_frame_with_limit, write_hello_with_flags, write_insert_data, write_insert_end,
    write_insert_with_limit, write_node_status, write_query_settings_with_limit,
    write_query_stream_settings_with_limit, write_query_stream_with_limit, write_query_with_limit,
};
use crate::server::{InsertDecoder, append_insert_rows, flush_insert_rows};
use crate::tls::{self, ClientStream};
use coordinator::{
    Connection, DataType, DistributedTableProvider, Error, ErrorCode, QueryResult, Row,
    ServerContext,
};
use coordinator_cluster::{
    ClusterLogHook, ClusterLogLevel, LocalDiskProbe, LocalExecutor, NodeAuth, NodeEndpoint,
    NodeStatusInfo, NodeTransport, RemoteInsertStream, RemoteResultStream, is_transport_error,
};
use coordinator_files::DiskSpace;
use coordinator_sql::{Setting, quote_identifier};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io;
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;
use subtle::ConstantTimeEq;

/** Synthetic username sent in `HELLO` when authenticating with a node's personal `<secret>`. */
pub(crate) const NODE_AUTH_USER: &str = "__node__";

/** Maximum idle TCP connections retained per remote node in [`NativeNodeTransport`]. */
const MAX_POOL_PER_NODE: usize = 8;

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

    fn authorize_statement(&self, statement: &coordinator_sql::Statement) -> Result<(), Error> {
        self.db.authorize_statement(statement)
    }

    fn query_local(&mut self, sql: &str, settings: &[Setting]) -> Result<QueryResult, Error> {
        self.db.query_with_settings(sql, settings)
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
        if res.is_err() {
            self.db.abort_batch();
        }
        res
    }
}

/**
 * Pooled native TCP/TLS transport for [`coordinator_cluster::NodeCoordinator`].
 *
 * Keeps up to [`MAX_POOL_PER_NODE`] idle `HELLO_FLAG_LOCAL_ONLY` sessions per remote
 * endpoint ID and retries once with a fresh connection on stale-socket transport errors.
 */
pub(crate) struct NativeNodeTransport {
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
        self.idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|conn| !conn.current_db.eq_ignore_ascii_case(db));
    }
}

impl NativeNodeTransport {
    pub(crate) fn new() -> Self {
        Self {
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

    fn acquire(
        &self,
        endpoint: &NodeEndpoint,
    ) -> Result<(Arc<NodePool>, NativeNodeConn, bool), Error> {
        let pool = self.pool(&endpoint.id);
        if let Some(conn) = pool.checkout() {
            return Ok((pool, conn, true));
        }
        let conn = NativeNodeConn::connect(endpoint)?;
        Ok((pool, conn, false))
    }
}

impl NodeTransport for NativeNodeTransport {
    fn probe_status(&self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
        let (pool, mut conn, from_pool) = self.acquire(endpoint)?;
        let res = conn.probe_status(endpoint);
        match res {
            Ok(info) => {
                pool.checkin(conn);
                Ok(info)
            }
            Err(err) if from_pool && is_transport_error(&err) => {
                let mut fresh = NativeNodeConn::connect(endpoint)?;
                let info = fresh.probe_status(endpoint)?;
                pool.checkin(fresh);
                Ok(info)
            }
            Err(err) => {
                if !is_transport_error(&err) {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    fn query(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let (pool, mut conn, from_pool) = self.acquire(endpoint)?;
        let res = conn
            .ensure_database(current_db, endpoint)
            .and_then(|()| conn.query(sql, settings, endpoint));
        match res {
            Ok(result) => {
                pool.checkin(conn);
                Ok(result)
            }
            Err(err) if from_pool && is_transport_error(&err) => {
                let mut fresh = NativeNodeConn::connect(endpoint)?;
                fresh.ensure_database(current_db, endpoint)?;
                let result = fresh.query(sql, settings, endpoint)?;
                pool.checkin(fresh);
                Ok(result)
            }
            Err(err) => {
                if !is_transport_error(&err) {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    fn query_stream(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        let (pool, mut conn, from_pool) = self.acquire(endpoint)?;
        let opened = conn
            .ensure_database(current_db, endpoint)
            .and_then(|()| conn.begin_query_stream(sql, settings, endpoint));
        let (conn, columns, types) = match opened {
            Ok((columns, types)) => (conn, columns, types),
            Err(err) if from_pool && is_transport_error(&err) => {
                let mut fresh = NativeNodeConn::connect(endpoint)?;
                fresh.ensure_database(current_db, endpoint)?;
                let (columns, types) = fresh.begin_query_stream(sql, settings, endpoint)?;
                (fresh, columns, types)
            }
            Err(err) => {
                if !is_transport_error(&err) {
                    pool.checkin(conn);
                }
                return Err(err);
            }
        };
        Ok(Box::new(NativeResultStream {
            pool,
            conn: Some(conn),
            label: format!("{} ({})", endpoint.id, endpoint.address),
            columns,
            types,
            done: false,
        }))
    }

    fn begin_insert(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteInsertStream>, Error> {
        let (pool, mut conn, from_pool) = self.acquire(endpoint)?;
        let started = conn
            .ensure_database(current_db, endpoint)
            .and_then(|()| conn.begin_insert(prefix, format, settings, endpoint));
        let conn = match started {
            Ok(()) => conn,
            Err(err) if from_pool && is_transport_error(&err) => {
                let mut fresh = NativeNodeConn::connect(endpoint)?;
                fresh.ensure_database(current_db, endpoint)?;
                fresh.begin_insert(prefix, format, settings, endpoint)?;
                fresh
            }
            Err(err) => {
                if !is_transport_error(&err) {
                    pool.checkin(conn);
                }
                return Err(err);
            }
        };
        Ok(Box::new(NativeInsertStream {
            pool,
            conn: Some(conn),
            label: format!("{} ({})", endpoint.id, endpoint.address),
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
}

/** Active streaming query cursor pulling `STATUS_STREAM_BATCH` frames over a pooled connection. */
struct NativeResultStream {
    pool: Arc<NodePool>,
    conn: Option<NativeNodeConn>,
    label: String,
    columns: Vec<String>,
    types: Vec<DataType>,
    done: bool,
}

impl RemoteResultStream for NativeResultStream {
    fn columns(&self) -> &[String] {
        &self.columns
    }

    fn types(&self) -> &[DataType] {
        &self.types
    }

    fn next_batch(&mut self) -> Result<Option<Vec<Row>>, Error> {
        if self.done {
            return Ok(None);
        }
        let Some(conn) = self.conn.as_mut() else {
            self.done = true;
            return Ok(None);
        };
        let frame = read_frame_with_limit(&mut conn.stream, conn.max_message_size)
            .map_err(|e| map_io_error(e, &self.label, "read stream query batch"))?
            .ok_or_else(|| {
                self.done = true;
                self.conn = None;
                Error::new(
                    ErrorCode::IoError,
                    format!("node {} closed the connection mid-stream", self.label),
                )
            })?;
        let Some((&status, body)) = frame.split_first() else {
            self.done = true;
            self.conn = None;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {} sent an empty stream frame", self.label),
            ));
        };
        match status {
            STATUS_STREAM_BATCH => {
                let rows = decode_stream_batch(body, &self.types).ok_or_else(|| {
                    self.done = true;
                    self.conn = None;
                    Error::new(
                        ErrorCode::ProtocolError,
                        format!("node {} sent an invalid stream batch", self.label),
                    )
                })?;
                Ok(Some(rows))
            }
            STATUS_STREAM_END => {
                self.done = true;
                if let Some(conn) = self.conn.take() {
                    self.pool.checkin(conn);
                }
                Ok(None)
            }
            STATUS_ERROR => {
                self.done = true;
                // A clean SQL error terminated the stream; the socket is synchronized for reuse.
                if let Some(conn) = self.conn.take() {
                    self.pool.checkin(conn);
                }
                Err(decode_status_error(body, &self.label))
            }
            other => {
                self.done = true;
                self.conn = None;
                Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {} sent unexpected stream status {other}", self.label),
                ))
            }
        }
    }
}

/** Active streaming `INSERT` handle over a single [`NativeNodeConn`]. */
struct NativeInsertStream {
    pool: Arc<NodePool>,
    conn: Option<NativeNodeConn>,
    label: String,
}

impl RemoteInsertStream for NativeInsertStream {
    fn send_chunk(&mut self, data: &[u8]) -> Result<(), Error> {
        let conn = self.conn.as_mut().ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                "remote insert stream already closed",
            )
        })?;
        conn.send_insert_data(data, &self.label)
    }

    fn finish(mut self: Box<Self>) -> Result<(), Error> {
        let mut conn = self.conn.take().ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                "remote insert stream already closed",
            )
        })?;
        match conn.finish_insert(&self.label) {
            Ok(()) => {
                self.pool.checkin(conn);
                Ok(())
            }
            Err(err) => {
                if !is_transport_error(&err) {
                    self.pool.checkin(conn);
                }
                Err(err)
            }
        }
    }
}

/** One persistent native TCP/TLS session to a remote CoordinatorDB node. */
struct NativeNodeConn {
    stream: ClientStream,
    max_message_size: usize,
    current_db: String,
}

/** Open a TCP (and optional TLS) client stream to `endpoint` with its configured timeout. */
pub(crate) fn connect_endpoint_stream(endpoint: &NodeEndpoint) -> Result<ClientStream, Error> {
    let timeout = Duration::from_millis(endpoint.timeout_ms);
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

impl NativeNodeConn {
    fn connect(endpoint: &NodeEndpoint) -> Result<Self, Error> {
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut stream = connect_endpoint_stream(endpoint)?;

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
        write_hello_with_flags(
            &mut stream,
            HELLO_FLAG_LOCAL_ONLY,
            "coordinator-node",
            VERSION,
            user,
            password,
            "default",
            metadata,
        )
        .map_err(|e| map_io_error(e, &label, "send HELLO"))?;

        let frame = read_frame_with_limit(&mut stream, crate::protocol::MAX_FRAME)
            .map_err(|e| map_io_error(e, &label, "read HELLO response"))?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("node {label} closed the connection during HELLO"),
                )
            })?;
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

        Ok(Self {
            stream,
            max_message_size: hello.max_message_size as usize,
            current_db: hello.database.to_owned(),
        })
    }

    fn probe_status(&mut self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        write_node_status(&mut self.stream)
            .map_err(|e| map_io_error(e, &label, "send node status probe"))?;
        let frame = read_frame_with_limit(&mut self.stream, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "read node status probe"))?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("node {label} closed the connection during status probe"),
                )
            })?;
        let body = unpack_status(&frame, &label)?;
        let payload = decode_node_status(body).ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent an invalid node status response"),
            )
        })?;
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

    fn ensure_database(&mut self, db: &str, endpoint: &NodeEndpoint) -> Result<(), Error> {
        if self.current_db.eq_ignore_ascii_case(db) {
            return Ok(());
        }
        let sql = format!("USE {}", quote_identifier(db));
        self.query(&sql, &[], endpoint)?;
        self.current_db = db.to_owned();
        Ok(())
    }

    fn query(
        &mut self,
        sql: &str,
        settings: &[Setting],
        endpoint: &NodeEndpoint,
    ) -> Result<QueryResult, Error> {
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        if settings.is_empty() {
            write_query_with_limit(&mut self.stream, sql, self.max_message_size)
        } else {
            write_query_settings_with_limit(&mut self.stream, sql, settings, self.max_message_size)
        }
        .map_err(|e| map_io_error(e, &label, "send query"))?;

        let frame = read_frame_with_limit(&mut self.stream, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "read query response"))?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("node {label} closed the connection during query"),
                )
            })?;
        let body = unpack_status(&frame, &label)?;
        let decoded = decode_result(body).ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent an invalid query result"),
            )
        })?;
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

    fn begin_query_stream(
        &mut self,
        sql: &str,
        settings: &[Setting],
        endpoint: &NodeEndpoint,
    ) -> Result<(Vec<String>, Vec<DataType>), Error> {
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        if settings.is_empty() {
            write_query_stream_with_limit(&mut self.stream, sql, self.max_message_size)
        } else {
            write_query_stream_settings_with_limit(
                &mut self.stream,
                sql,
                settings,
                self.max_message_size,
            )
        }
        .map_err(|e| map_io_error(e, &label, "send stream query"))?;

        let frame = read_frame_with_limit(&mut self.stream, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "read stream header"))?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("node {label} closed the connection during stream header"),
                )
            })?;
        let Some((&status, body)) = frame.split_first() else {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent an empty stream header"),
            ));
        };
        match status {
            STATUS_STREAM_HEADER => decode_stream_header(body).ok_or_else(|| {
                Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {label} sent an invalid stream header"),
                )
            }),
            STATUS_ERROR => Err(decode_status_error(body, &label)),
            other => Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent unexpected stream header status {other}"),
            )),
        }
    }

    fn begin_insert(
        &mut self,
        prefix: &str,
        format: &str,
        settings: &[Setting],
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        write_insert_with_limit(
            &mut self.stream,
            prefix,
            format,
            settings,
            self.max_message_size,
        )
        .map_err(|e| map_io_error(e, &label, "begin streaming INSERT"))
    }

    fn send_insert_data(&mut self, data: &[u8], label: &str) -> Result<(), Error> {
        if data.is_empty() {
            return Ok(());
        }
        let max_chunk = self.max_message_size.saturating_sub(1).max(1);
        for chunk in data.chunks(max_chunk) {
            write_insert_data(&mut self.stream, chunk, self.max_message_size)
                .map_err(|e| map_io_error(e, label, "send INSERT data"))?;
        }
        Ok(())
    }

    fn finish_insert(&mut self, label: &str) -> Result<(), Error> {
        write_insert_end(&mut self.stream, self.max_message_size)
            .map_err(|e| map_io_error(e, label, "finish INSERT"))?;
        let frame = read_frame_with_limit(&mut self.stream, self.max_message_size)
            .map_err(|e| map_io_error(e, label, "read INSERT response"))?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("node {label} closed the connection during INSERT"),
                )
            })?;
        let _ = unpack_status(&frame, label)?;
        Ok(())
    }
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
    let code = match err.kind() {
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => ErrorCode::TimeoutExceeded,
        _ => ErrorCode::IoError,
    };
    Error::new(code, format!("node {label} failed to {action}: {err}"))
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
